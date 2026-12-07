# OlmoEarth, Gundi and EarthRanger — Current Workflow

Updated 2026-10-26. Describes the connector prototype in [PR #2](https://github.com/PADAS/gundi-integration-olmoearth/pull/2), not a verified live deployment.

## Which application am I looking at?

| Application | What it does | What we configure there |
| --- | --- | --- |
| OlmoEarth Studio/API | Owns projects, areas, models, predictions and vector results | Model/vectorization configuration, project access, reusable areas |
| Gundi portal/API | Configures integration instances, actions and delivery routes | OlmoEarth URL/token, project/model/AOI, classes, cadence, destination |
| Our Gundi action runner | Executes the monitor workflow | Python code and runner deployment settings |
| EarthRanger map/event UI | Shows events delivered to the destination | Inspect polygons, dates and event details |
| EarthRanger admin / event-type form builder | Defines the destination event types and fields | Event type identifier, fields and geometry/presentation settings to verify |
| Local runner `/docs` | API explorer for calling runner endpoints | Development inspection; it is not the Gundi partner form |

The supplied [admin link](https://olmoearth.dev.pamdas.org/admin/login/?next=%2Fadmin%2Fform-builder%2Fevent-types) identifies itself as **EarthRanger Administration (advanced view)**. Its `next` parameter points at the event-type form builder. The hostname includes OlmoEarth because it is the named EarthRanger development site; it is not the OlmoEarth prediction API or the Gundi portal. Only the login page was inspected. Existing event types, account permissions, routing and successful polygon rendering remain unverified.

There are two different forms: Gundi's integration form describes **what to monitor**; EarthRanger's event-type form describes **how the resulting event is structured/displayed**. The connector's `event_type` must agree with the destination mapping. Do not assume old notes about automatic event-type creation or point-versus-polygon behavior are verified for this site.

## Components and data flow

```mermaid
flowchart TD
    Partner[Partner] --> Portal[Gundi portal: monitor form]
    Portal --> Config[Gundi API and saved configuration]
    Scheduler[Gundi scheduler] --> Messages[Messaging / PubSub]
    Messages --> Runner[Our OlmoEarth action runner]
    Config --> Runner
    Runner <--> Redis[Redis: one ledger value per monitor]
    Runner -->|Create and poll predictions| OE[OlmoEarth API and inference]
    OE -->|Vector polygons and properties| Runner
    Runner -->|Send filtered events| Ingest[Gundi ingestion API]
    Ingest --> Route[Gundi routing and destination delivery]
    Route --> ER[EarthRanger map and event timeline]
    Admin[EarthRanger admin: event-type schema] -. configures .-> ER
```

These are logical responsibilities, not a verified deployment inventory. Gundi invokes the runner; merely starting the runner does not start its schedule. Opening EarthRanger displays delivered events and does not initiate inference.

## One monitoring cycle

1. Save one Gundi integration for one area, monitored with one model at a time. Configure the OlmoEarth base URL and token, project, model, area geometry, selected `post_change` labels and cadence.
2. Gundi triggers Submit LCC Predictions every four hours when enabled. The runner checks whether an extra prediction date or the selected weekly or monthly slot is due. Scheduled submission defaults off. A run that submits nothing, and a collection run with nothing to send, read or retry, writes no activity-log entry.
3. Search for the slot's unique prediction name; adopt a single match, otherwise call `POST /api/v1/predictions` once. Record the job (name, prediction ID, reference time, selected classes) only once a prediction ID is in hand, so a lost response is recovered by name on the next run and any failure leaves the slot due. Use a model already configured for vectorization; there is no request-level vectorization flag.
4. Collect LCC Events polls `GET /api/v1/predictions/{id}`. Once complete, read the nested `result.id`.
5. Search `POST /api/v1/prediction-results/{result_id}/features/search` with AOI and class filters. Read date properties from the returned polygons and apply any fixed `changes_since` cutoff locally.
6. For each page, build an event for every monitored detection and key it by change (`site_id` and change type). A change not alerted before becomes a new event; a change an earlier prediction alerted becomes an update to that event; further polygons of a change already handled in this prediction send nothing. Save the alert records together with the page's outbox. Post the new events to Gundi and keep each one's Gundi ID from the acknowledgement, then PATCH each update, saving after each one so a run cut off at the runner's deadline resumes with the rest; once all are done, advance the page checkpoint. If the post fails, the same batch is sent again on the next run (at-least-once delivery). If Gundi names no more than half of the new events as ones it will not accept, the rest is sent once more; when Gundi accepts it, the named events are set aside with a warning in the activity log, and their changes are no longer counted as alerted. In every other case the whole batch stays in the outbox.
   Each event carries the detection polygon as a GeoJSON Feature in `geometry` and no point `location`, so the EarthRanger event type must use polygon geometry.
7. Gundi routes events to EarthRanger. An ingestion receipt does not prove final destination delivery; verify that separately.

The model reference time is the due slot minus an imagery lag (the **Imagery lag (days)** setting, 14 by default). Its own model configuration controls which imagery it needs around that time; a model that needs imagery after the reference date needs a longer lag. Cadence is not the model's observation window or date precision.

## Change dates and repeated detections

The polygon comes from `post_change`; the change date is an auxiliary property of that polygon. The connector reads the change date from the polygon's `ts_start` property (an ISO date; `ts_end` is passed through in event details). The property and its precision are set in code (`CHANGE_DATE_PROPERTY`, `CHANGE_DATE_PRECISION`), not in the form. Raw timestep indices and encoded month counts are rejected instead of guessed into dates.

- `recorded_at`: estimated occurrence date, represented as UTC midnight.
- `first_discovered_at`: when the connector found the detection.
- `changes_since`: optional fixed cutoff; never advances as a polling watermark.

A late-finishing prediction can therefore report an older change. Each prediction looks back years, so later predictions find the same changes again. Each change (one change type at one `site_id`, the geohash cell of about 150 m containing the polygon) has one EarthRanger event: the first prediction to find it creates the event, and later ones update its details with the newer detection (`last_seen_at`, change window, prediction IDs, viewer link). The polygon, title and event date stay as first sent, since Gundi updates event details only. A site's progression (cleared, then mined, then a road) arrives as separate events that share a `site_id`. The grid cell is a stand-in for site or change tracking on OlmoEarth's roadmap: a site that crosses a cell edge is reported as new, and unrelated changes in one cell share an ID. A change a later prediction no longer finds keeps its event; resolving it is not implemented.

## State and delivery

Each monitor's state is one value in the runner's Redis, `integration_state.<integration>.lcc_monitor_v1.no-source`, written through the template's `IntegrationStateManager.set_state`, plus a short-lived `...lcc_monitor_v1.lock` key (the template's `set_if_absent`) while a run holds the lock. Only this connector uses these keys; the Redis server and the other integrations' state are unaffected.

```mermaid
flowchart LR
    subgraph Ledger["Ledger value for one monitor"]
        Jobs["jobs: prediction, offset, status, selected classes"]
        Alerts["alerts: site and change type to Gundi event ID, last prediction"]
        Outbox["outbox: one page's new events and updates"]
    end
    Page[Feature page] --> Route[Key each detection by change]
    Alerts --> Route
    Route -->|alert records, saved with the outbox| Alerts
    Route -->|new changes and updates| Outbox
    Outbox -->|Gundi event IDs from acknowledgements| Alerts
    Outbox -->|after Gundi accepts all: offset advances| Jobs
```

The outbox holds one page at a time. Delivery is at least once: a failed or unacknowledged post leaves the page in the outbox, and the next run sends the same batch again before reading anything new. A rare duplicate keeps its `external_event_id`, so it can be recognized in EarthRanger. The one exception to resending is an event Gundi explicitly rejects while accepting the others on its page, when no more than half of the page is rejected and the job has set aside no more than 20 events in all: it is removed from the page, recorded on the job and reported in the activity log, so it cannot hold the page back.

A page with nothing to send skips straight to the commit. Search is limited to the 10,000-feature window; reaching it marks the job `needs_export` without blocking later runs. A raster-only result, a changed result ID, a malformed detection, a prediction deleted in OlmoEarth, or one still unfinished 3 days after submission fails that job, and the next scheduled submission proceeds. Every stopped job (failed, cancelled, timed out or `needs_export`) also logs a warning in the portal's activity log. Redis needs durable storage/backups for live use: losing the ledger means every change is sent as a new event again.

## Reusable areas — agreed next step, not implemented

The partner should see the selected project's existing areas and choose one, or choose **Create new area**. They name and draw/upload the boundary, save it to the OlmoEarth project, and the newly returned area ID becomes available for future selections.

The desired connector contract is an area ID plus a resolved geometry snapshot for the prediction/filter boundary. The current code accepts geometry directly and snapshots the configuration per job. It does not yet list or create areas. Verify the Studio list/create endpoints, permissions and Gundi reference-field/map/upload support before implementing this flow. An edited boundary applies from the next submitted job; each job keeps the area it was submitted with.

## Credentials and configuration

| Value | Where it belongs | Current state |
| --- | --- | --- |
| OlmoEarth environment URL | Gundi integration site/base URL | Placeholder |
| OlmoEarth API token | Authenticate action; Bearer header on OlmoEarth requests | Placeholder |
| Project/model/AOI | Collect LCC Events action | Placeholder examples |
| Gundi OAuth and API settings | Runner deployment/local environment | Example defaults and secret placeholder; confirm with Gundi team |
| EarthRanger destination credentials and mapping | Gundi route/destination | Not verified |
| EarthRanger admin login | EarthRanger website | User has a login; separate from API credentials above |

Do not put real secrets in notes or committed examples. An EarthRanger admin login alone does not supply Gundi OAuth or an OlmoEarth API token.

## Code layout and current implementation status

| File | Responsibility |
| --- | --- |
| `actions/configurations.py` | Form fields and validation |
| `actions/handlers.py` | Gundi action wiring |
| `actions/tasked_monitor.py` | Submission, polling, pagination and recovery; features to detections |
| `actions/tasked_state.py` | Tasked ledger models (jobs, schedule) and monitor identity |
| `olmoearth/client.py` | OlmoEarth HTTP calls and API schemas |
| `olmoearth/detection.py` | The source-independent `Detection` and change dates |
| `olmoearth/change_events.py` | Site IDs and event payloads |
| `olmoearth/ledger.py` | Alerted changes (by site and change type), outbox and thumbnail records |
| `olmoearth/delivery.py` | One-shot Gundi posting and acknowledgement check |
| Shared `routers/actions.py` | Runner HTTP action endpoints |
| Shared services | Gundi authentication/configuration, Redis and ingestion |

The shared runner code (`app/services`, from the upstream action-runner template) is unchanged; the connector only calls its existing helpers.

The implementation is on `olmoearth-integration` in PR #2, based on the fork's `main` (the fork has no `develop`). The latest revision passes 431 local tests, including an end-to-end monitor test against a disposable Redis (`OLMOEARTH_TEST_REDIS_URL`); without it that test skips. This proves mocked contracts/workflows, not a live end-to-end deployment. No live prediction or event has been sent in this work. Studio PR #3226 and a new cross-result/events API are not prerequisites.

## Pilot completion criteria

Use one small mining AOI. Confirm credentials and date semantics; register/deploy the runner with Redis; configure the Gundi route and EarthRanger event type; submit a real prediction; inspect its polygons; collect; verify geometry, date and fields in EarthRanger. Run a second reference date and check that repeats update their first event rather than adding new ones. Only then enable recurring submission and validate cost, recovery and multiple cycles. Studio viewer links/thumbnails, destination updates, large-result export and real site/change tracking from OlmoEarth remain follow-up work.

## Public viewer links (November 18, 2026)

Set `viewer_config_id` in Collect LCC Events to
`b1eeb680-1dc1-4e97-8636-6c4156bbbe9a` for the production pilot. The production
pilot example includes it; other integrations default to no publication.
This setting is snapshotted when a job is submitted, so it applies to new jobs,
not jobs already saved or events already delivered.

On completion, collection reads the existing viewer and adds both the Studio
prediction ID and result ID using `PUT /api/v1/viewer_config/{id}`. It preserves
existing associations, publishing state, layout and metadata. Explicit result
association causes Studio to make that result publicly readable. The viewer must
already be public, and the token needs BUILD permission and access to the viewer
and prediction. A transient publication failure (a connection error, a timeout,
lock contention, 429 or 5xx) stops collection before new events are sent;
retrying collection re-reads the config and does not duplicate associations.
If there have been at least 10 such failures over at least 40 hours, or on any
other error (a private or missing viewer, a token without permission, an
unexpected response), the connector logs a warning and sends the prediction's
events without a viewer link. The viewer is optional; the detections
are not.
Runner updates to the same viewer are serialized through Redis. Studio's current
API has no compare-and-swap protection, so manual edits or other clients must not
update that viewer concurrently with collection.

Events retain `prediction_id`, `prediction_result_id`,
`oe_prediction_result_id`, and `oe_prediction_result_file_id`, and add the
viewer link as both `olmoearth_link` and `prediction_viewer_url`. The URL points to
`https://olmoearth.allenai.org/viewer/{viewer_config_id}?color_by=post_change&prediction_ids={prediction_id}`
with a map hash centered on the event polygon. The Studio prediction ID is supplied
using the canonical `prediction_ids` parameter supported by the published viewer
in monorepo PR #62 (verified at `a412ccab2`). The viewer checks only the matching
prediction among its configured results and preserves the map hash and
`color_by`. Predictions outside that configuration are not loaded, so publication
must precede delivery. The singular `prediction_id` is also accepted. Satellite
imagery defaults on for signed-in users and remains off for signed-out visitors;
the connector leaves that parameter unset. It does not select an individual feature. This link
host is production, so configure this option only against production Studio.

The default event type (Create EarthRanger Event Type) shows the link in its
**OlmoEarth Link** field, `olmoearth_link`. An event type set up by hand before that
can map `event_details.prediction_viewer_url`, which carries the same URL, to a
URL/link field instead. An update from a prediction without a viewer clears both
(`olmoearth_link` to `""`, the form field's default). Do not replace the raw result/file IDs with URLs: they identify different
objects and remain useful for debugging. Verify the destination's actual link
widget and mapping before deploying. This change does not modify the live form,
viewer, or already-delivered events.
