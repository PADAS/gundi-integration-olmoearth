# gundi-integration-olmoearth

Prototype of a scheduled LCC change monitor using the public APIs on OlmoEarth Studio
`develop`. It does **not** depend on Studio PR #3226 or a cross-result feature endpoint.
One saved Gundi integration is one monitor of an area with a model; create another integration for another area.

See the [component and workflow overview](docs/gundi-earthranger-workflow.md) for diagrams,
application roles, credentials, and planned reusable-area support.

## View and run

The PR contains a backend connector; it does not deploy a website. Gundi's portal
renders the registered action schemas as forms. See [local development](local/LOCAL_DEVELOPMENT.md#viewing-the-olmoearth-prototype)
for API browsing, the services needed for the real form, and staging setup.

## Monthly monitors (the only kind offered now)

OlmoEarth runs its land change model over the whole world each month and publishes the
map as a new run. A monthly monitor reads that run for its area and sends the changes it
finds; it submits no prediction, so it needs no project or model.

Monthly monitors read the global map from OlmoEarth's public CDN, at
`https://data-cdn.olmoearth.allenai.org/land-change/`. OlmoEarth publishes one folder per
monthly run, named by its date (`20261201/`). Each run holds the 10 m GeoZarr map and,
built from it, Parquet counts of changed pixels per Web Mercator tile
(`lcc_counts_v1/`, with a `manifest.json` written last). Other folders, such as model
experiments, are left alone.

On each Collect LCC Events run, a monthly monitor lists the folder and takes the newest
dated run whose counts manifest is published (`app/olmoearth/land_change.py`). It keeps
the runs it has read in its state, so a new run becomes a job once, after any run it is
still reading. No token is needed to read the map, and no setting changes each month.

The deployment can set these environment values (in Gundi's infra, never in this public
repository):

| Setting | What it is |
| --- | --- |
| `OLMOEARTH_API_TOKEN_FILE` | The path of a file holding the connector's own OlmoEarth API key. Monthly monitors use the key only to find and render satellite thumbnails, and fall back to the token saved in their Authenticate action when the connector has none. With neither, they still send events, without thumbnails. Every other action (listing projects and models, weekly monitors) uses only the integration's saved token, since this one is shared by every organization. The file is read each time the key is needed. |
| `OLMOEARTH_API_TOKEN` | The same key, given directly, for running locally. Ignored when `OLMOEARTH_API_TOKEN_FILE` is set. |
| `OLMOEARTH_API_TOKEN_ORIGINS` | The OlmoEarth origins the connector's own key may be sent to, comma-separated. Defaults to `https://olmoearth.allenai.org`. An integration's owner sets its base URL, so an integration pointed anywhere else needs a token of its own. |
| `OLMOEARTH_LAND_CHANGE_URL` | Where the runs are published. Defaults to the CDN above. |
| `OLMOEARTH_LAND_CHANGE_RUN` | Optional. A run (`YYYYMMDD`) to read instead of the newest, to hold monitors on one run or roll back. Unset, monitors follow the newest run. |

In Gundi's deployment the key is the `olmoearth-api-token` secret in Secret Manager, mounted
into the service as the file `OLMOEARTH_API_TOKEN_FILE` names. To replace it, add a new
version to the secret in each environment's project. Nothing is redeployed or restarted:
the next action that needs the key reads the new one.

```bash
read -rs TOKEN && printf %s "$TOKEN" | gcloud secrets versions add olmoearth-api-token --project <project> --data-file=-
```

A key file that is missing or empty stops the actions that need the key, with "The
connector's own OlmoEarth API token could not be read"; the key in `OLMOEARTH_API_TOKEN`
is not used in its place.

A monthly monitor saved when monthly monitors submitted their own predictions carries on
without a reset. On its first Collect LCC Events run it keeps its alerted changes, any page
waiting to be delivered and queued thumbnails. A prediction it was still waiting for or
reading is stopped and named in the activity log. Once nothing is waiting to be delivered,
each change it alerted moves from its geohash cell and the tasked model's type name to the
tile holding that cell and the global map's name (`mining` becomes
`new_mining_or_quarry`), so the global map finding the change again updates its event
rather than creating a second one.

Listing the folder works because the CDN can read the whole bucket. If that ever stops,
monitors report that no run is published, and `OLMOEARTH_LAND_CHANGE_RUN` keeps them going.

The form asks only for the area, the change types, an optional cutoff date, thumbnails and
the EarthRanger event type. Each month's map looks back over the same years, so a later run
finds most changes again. A change it finds as it was sends nothing; one that differs (its
dates, outline, pixel count or confidence) updates its first event. Submit LCC Predictions
does nothing for a monthly monitor and logs nothing. Check Prediction Status names the
newest run and how far the monitor has read it.

### How changes are found

A monitor reads the counts of the level-16 tiles (about 600 m across at the equator) that
overlap its area, reading only the Parquet footers and row groups that hold them. It keeps
pixels at least 50% confident (the Land Change page's default), of the selected change types
(**Select all change types** reads every change the map holds, including ones the list does
not name),
starting on or after the cutoff date. Neighbouring tiles that saw the same change type
become one detection, which is sent only if it meets the monitor's **Change confidence**:

| Change confidence | Half of the change's pixels are at least |
|---|---|
| High (default) | 90% likely to have changed |
| Medium | 80% |
| Low | 50%, everything the Land Change page shows by default |

The bar is on the median pixel because nearly every changed tile holds some very confident
pixels: a bar on single pixels would keep almost every change. In four 10 × 10 km areas
(Angola, Kenya, Peru, Ghana) High kept 34–59% of the changes Low finds and Medium 69–87%.
A new level applies from the next run; events already sent stay.

- **Outline:** its tiles, clipped to the area. Outlines are tile-sized; the GeoZarr map
  could sharpen them to 10 m pixels later.
- **Dates:** from the start of the earliest month a change started to the end of the latest
  month one ended, capped at the run's last day of imagery. The counts give months for the
  last 24 months and calendar years before that; an event says which in
  `change_date_precision` (`month` or `year`). They are sent as `ts_start`/`ts_end`, so
  the events look the same as a weekly monitor's.
- **Details:** `post_change`, what it replaced (`pre_change`), `changed_pixels`, the area in
  km², the median confidence (`confidence_pct`), the highest one as `change_score_max_num`
  (0–255) and the run it came from.

Change types saved before the global map's names map onto them: `mining` is
`new_mining_or_quarry`, `new_crop_field` is `new_agriculture`, and `water_expand` is
`land_to_water`.

Each event's OlmoEarth Link (`olmoearth_link`) opens the change on Studio's Land Change
page, in the run it was found in: `land-change?run=<run>&when=<first month>..<last
month>&at=<lon>,<lat>#15/<lat>/<lon>`. `at` opens the change's details, where Studio also
asks for feedback, but only for a change the page's filters show, so the link always sets
`when` and lowers `confidence` for a change scored below the page's default of 50%. An
update points the link at the newer run.

## Feedback from EarthRanger

EarthRanger users answer "Is this detection correct?" on an event. For now the answers stay
in EarthRanger, and EarthRanger hands them over each month as an export of the answered
events. The connector sends no feedback itself.

The answer is kept in three fields of the event's form, which have to be added to the
event type in EarthRanger's form builder:

| Field | Values |
| --- | --- |
| `oe_feedback_correct` | Yes, Partly or No |
| `oe_feedback_issues` | Any of: No change occurred, Incorrect change type, Incorrect land cover, Incorrect dates |
| `oe_feedback_comment` | Free text |

What the export needs, per answered event of the monitor's event type: the event's ID and
last update time, its `event_details` (which hold `prediction_id`, `prediction_result_id`,
`feature_id`, `external_event_id` and the three answers), and its polygon or location. JSON
from EarthRanger's events API is easiest to read.

The connector never sends the three fields, so an update to an event leaves the user's
answer as it is. An event is updated only when a later month's detection of its change
differs, so an answer is read beside the change it judged, or the same change grown. This
relies on Gundi and EarthRanger merging an update into the event's details rather than
replacing them; if they replace them, an update would drop the answer.

`app/olmoearth/feedback.py` turns one exported event into OlmoEarth prediction feedback in
the format Studio's Land Change page saves: a rating (Yes 1, Partly 0, No -1) and a comment
whose first lines are the "what's wrong" options picked, followed by the user's comment
(marked "From EarthRanger"). `OlmoEarthClient.create_feedback` saves it. A script to load a
monthly export is still to be written; the token it uses must not be read-only, and the
feedback is saved under that token's OlmoEarth user.

## Weekly monitors (paused)

Weekly monitors submit their own ("tasked") predictions. They are hidden from the form for
now, not removed: `WEEKLY_MONITORS_ENABLED` in `app/actions/configurations.py` brings back
the frequency, project, model, schedule and imagery-lag settings. A monitor saved with
`cadence: weekly` still runs as before. The rest of this section, and most of this README,
describes them.

## Configure a weekly monitor

The Gundi action schemas generate the form. Use the integration's base URL for the
OlmoEarth environment and configure its Authenticate action with the API token.
[Placeholder examples](examples/README.md) cover both settings and the separate
Gundi runner credentials.

1. Save **Collect LCC Events** (`pull_events`) using `examples/lcc-monitor-weekly.json` as a
   starting point. Every ID and the small example polygon are placeholders. Replace the
   project/model, area and date-property name through the form. Project and
   model are UUIDs (as in their Studio URLs). Portals with reference-data support offer
   them as dropdowns once Authenticate is saved: projects the token can access, then the
   finished fine-tuned models in the chosen project. Otherwise they are text fields.
2. Choose mining or other `post_change` labels in the multi-select, or enable **Select all
   change types**. The enum is the current LCC legend, excluding nodata and `none`; verify
   it against the selected registered model before using a different model version.
3. Set the first prediction date and a weekly or monthly frequency. Select a
   recent start date unless you intentionally want historical catch-up. Monthly
   slots retain the original day, clamping to the month's last day as needed.
4. Use a model configured to polygonize `post_change` with auxiliary properties and an
   actual ISO date field. Studio has no prediction-request vectorization flag. Raw
   timestep indices and encoded month counts are rejected, not guessed into dates.
5. Save **Submit LCC Predictions** (`submit_predictions`). Scheduled submission defaults
   to disabled; enable it when ready, or run the action manually to submit one due job.
   A manual action can incur OlmoEarth prediction charges.
6. Configure the Gundi route/EarthRanger event type and verify polygon rendering in the
   destination. The event carries the polygon as a GeoJSON Feature, so the EarthRanger event type must use polygon geometry.

The prediction API requires a project. A partner project is a useful default; Studio rejects
a project the API token cannot use.
Neither IDs nor the OlmoEarth environment are hardcoded in the connector.

## Workflow

| Action | Schedule | Behavior |
| --- | --- | --- |
| `auth` | on demand | Verify token using authenticated prediction search. |
| `submit_predictions` | every four hours, opt-in | Submit one due schedule slot if no job is in flight. |
| `pull_events` | every four hours, at :15 | Poll the active job, filter features, and deliver events. |
| `check_prediction_status` | on demand | Ask OlmoEarth how the latest prediction is doing. Changes nothing. |
| `reset_monitor` | on demand | Forget everything the monitor has saved, so it starts again from its settings. |
| `list_projects` | reference lookup | Project dropdown: projects the API token can access. |
| `list_models` | reference lookup | Model dropdown: finished fine-tuned models in a project. |

Submission calls `POST /api/v1/predictions`, saves its ID, and collection polls
`GET /api/v1/predictions/{id}` until complete.

Both scheduled actions have work only around a prediction, so a run with nothing to do
writes no activity-log entry. For Submit LCC Predictions that is a run that submitted
nothing (no date due, a prediction still in flight, or another run in progress). For
Collect LCC Events it is a run that sent, updated, read and retried nothing while no
prediction was active or OlmoEarth was still running it. These actions log no start
entry, only a completion entry for a run that did something. Failures and warnings
are always logged. To see where a quiet monitor stands, run **Check Prediction Status**. Collection reads the actual nested
`result.id`, then pages `POST /api/v1/prediction-results/{result.id}/features/search`.
The area and selected post-change labels filter features. Opening EarthRanger does not
trigger inference: it displays events delivered through Gundi.

The model reference time is the schedule slot minus the **Imagery lag (days)** setting
(14 by default). Start and end are both that reference time. The model's own configuration
determines which imagery it needs around that time. A model that only looks back works
with 14 days. A model that also needs imagery after the reference date needs a lag longer
than that later period. The lag applies to predictions submitted after it is changed.

Before it sends a prediction, Submit LCC Predictions reads the model from OlmoEarth. When
the model says how many months of imagery it needs after the reference date
(`wizard_answers.lookahead_duration`, present on models built with Studio's fine-tuning
wizard) and that period would end in the future, the action fails with the lag to set and
submits nothing. The same prediction date is tried again on the next run. The lag it names,
31 days for each month plus one, is long enough for every prediction date.

The result of a submission says how the check went (`lookahead_check`): `passed`,
`not_stated`, `unreadable` when the model states something that is not a usable number of
months, or `skipped` when the model could not be read. Only `passed` means the model was
checked. A model that does
not say is not checked: with too short a lag OlmoEarth stops its prediction with
"observation window extends to ..., which is in the future", shown as a warning in the
Collect LCC Events activity log. That the period is counted in months was read off one
refused prediction; OlmoEarth does not document the unit.

Frequency does not set that
lookbehind or imply event-date precision. Missed slots catch up oldest first, with at most one job in flight.

**Extra prediction on** sends one prediction on that date (or as soon as it is due),
on top of the schedule and without moving it. Set it to today to send one now; each date
runs once, so saving the form again does not resend it.

## Resetting a monitor

**Reset Monitor** removes everything the monitor has saved: its predictions, its schedule
position, the changes it has already alerted on, and events and thumbnails waiting to be
sent. Use it for a monitor whose project was changed (the other actions refuse to run
until then) or for a test monitor to start over. A new integration does the same without
losing the old one's history.

- It runs only when **Confirm with today's date (UTC)** is today's date. A confirmation
  saved earlier stops working the next day.
- It does not run while another action of the monitor is running; the result is then
  `already_running`.
- The result says what was forgotten. A prediction still in flight keeps running in
  OlmoEarth, but nothing collects its result.
- Events already in EarthRanger stay there. The monitor no longer knows about them, so a
  change it alerted on before is sent again as a new event when a prediction submitted
  after the reset finds it, and the earlier event is no longer updated.
- Every prediction after a reset is a new one. Its name carries how often the monitor was
  reset (`gundi:<integration id>:r1:<date>`), so the monitor never picks up, by name, a
  prediction from before the reset and sends its events a second time.
- The schedule counts from the first prediction date on or after today. A date that
  already ran before the reset, today's or the **Extra prediction on** date, runs again.
  The result carries a warning when **Extra prediction on** is still set to today or an
  earlier date; clear the field first if a prediction for that date is not wanted.
- The confirmation holds for the rest of the day in UTC, so the action can be run again
  that day and resets again.

## Watching a prediction

Collection looks at the prediction only when **Collect LCC Events** runs, every four hours.
In between:

- **Check Prediction Status** asks OlmoEarth about the prediction in flight (or the latest
  one, when none is) and reports OlmoEarth's own status and message, how long ago it was
  submitted, the monitor's status for it, and what happens next. It reads only: nothing is
  collected, sent or saved, so it can be run at any time, also while another action runs.
- The result of **Submit LCC Predictions** carries the prediction's ID and name and
  `olmoearth_project_url`, the project's page in OlmoEarth Studio.
- The `job` in the result of **Collect LCC Events** carries `olmoearth_status`, what
  OlmoEarth said when that run asked, and the same link.

## Dates and repeated detections

- `recorded_at` uses the polygon's `ts_start` date (start of the change window), encoded as UTC midnight; `ts_end` is in `event_details`.
- `event_details` fills the EarthRanger "OlmoEarth Detection" form by its field keys:
  `change_outcome`, `class_id`, `area_sq_km`, `oe_created_at`, `oe_prediction_result_id`,
  `oe_prediction_result_file_id`, and `oe_start_time`/`oe_end_time` (the change window,
  `ts_start`/`ts_end`). The form-key mapping is `FORM_FIELDS` in `app/olmoearth/change_events.py`.
  It is an estimate; `event_details.change_date_precision` (set in code per model) says how coarse.
- `first_discovered_at` is when the connector found the polygon. A late-discovered change
  is retained even if its estimated date predates the last poll.
- `changes_since`, if set, is a fixed initial event-date cutoff. It never advances as a cursor.
- The area, selected classes and `changes_since` are snapshotted per submitted job. Changing
  them affects future jobs, not a half-read result or already delivered history.
- A new schedule, or a changed first prediction date or frequency, starts from its first
  date on or after today (the next one, if a prediction was already sent today); it does
  not back-fill earlier dates.
- Environment/project changes require a new monitor integration, preserving old jobs
  instead of silently mixing identities; the refusal names the settings that changed. The
  event type can be edited freely.
- The model can be changed. Predictions already submitted finish with the model they were
  submitted with, and their events carry that model's ID; later predictions use the new
  model. The schedule, the alerted changes and anything waiting to be sent are kept, so a
  change the earlier model alerted on is updated, not alerted again. The change is noted once, as a warning
  in the Collect LCC Events activity log.
  - To run the new model before the next scheduled date, set **Extra prediction on** to a
    date that has not been used for an extra prediction. It starts once the prediction in
    flight, if any, has finished or stopped.
  - Check **Imagery lag (days)** against the new model. The change date precision is set
    in code (`CHANGE_DATE_PRECISION`).
  - A release from before the model could change refuses state saved by this one, so a
    rollback needs the saved model put back in the monitor state's identity.

Every new event gets a deterministic `event_details.external_event_id`. Gundi's REST
`source` identifies the monitor, **not** a per-event idempotency key. See the
[Gundi API guide](https://support.earthranger.com/en_US/become-a-data-provider/gundi-api).

Each change gets one EarthRanger event. A change is one `post_change` type at one site,
where `site_id` is `gh7:` plus the 7-character geohash (a cell about 150 m across) of a point
inside the polygon. Every prediction looks back years, so later predictions find the same
change again; each one replaces what the event says rather than adding an event:

| Detection | What is sent | Title |
| --- | --- | --- |
| A change no earlier prediction reported | A new event | `OlmoEarth: mining` |
| A change an earlier prediction reported | An update to that event's `event_details` (Gundi PATCH by the event's Gundi ID) | unchanged |
| More polygons of a change already handled in this prediction | Nothing | |

An update refreshes the change window, form fields, prediction IDs, viewer link
(`olmoearth_link`, the form's OlmoEarth Link field, and `prediction_viewer_url`) and
`last_seen_at`. It sends the whole details dict, with `external_event_id` and
`first_discovered_at` from the first detection, so it is correct whether the destination
merges or replaces details. Only a detection that differs from the one the event shows
updates it: OlmoEarth's provenance fields (`oe_*`, which name the result) are not compared,
so a run that finds the same change again sends nothing. Gundi updates event details only, so the polygon, title and
event date stay as first sent. Updates are silent: they do not reopen an event a ranger
resolved. When one prediction splits a change into several polygons in one cell, the event
shows the first polygon only. If Gundi rejects that polygon's new event, the change's other
polygons on the page are not sent in its place; the change goes out when a later page or
prediction finds it again. An update that fails for a reason that may pass (no connection, a 5xx, Gundi
not giving out the API key) is tried again on the next scheduled collection, not within
seconds, so one short outage does not use up its attempts. After three failed runs, or
at once for any other failure, it is dropped with a portal warning, and the event keeps
its earlier details. An event deleted downstream (Gundi answers 404) is no longer updated
or sent again, so a deletion stays a deletion. Each collection run reports `events_sent`,
`events_updated` and `known_changes`.

`site_id` is a stand-in until OlmoEarth assigns its own site or change-track IDs. A site
that drifts or grows across a cell edge gets a second ID and is reported as new, and two
unrelated changes in one cell share an ID.
In the portal the area of interest is shown on a map. It can be drawn there, or imported
from GeoJSON by pasting it or uploading a file. The map takes one polygon without holes; a
MultiPolygon is still accepted through the API. Antimeridian-spanning AOIs are rejected. Geometry is selected by intersection, not clipped
to the AOI.

## Recovery and completeness

Each monitor's state is one Redis value, `integration_state.<integration>.lcc_monitor_v1.no-source`,
written through `IntegrationStateManager.set_state`: the jobs and their per-result offsets,
the schedule position, one small record per alerted change (its Gundi event ID and the last
prediction that sent it), and the delivery outbox. Because it is one value, every save is
atomic. Configure durable Redis persistence/backups before a real deployment: losing it
means every change is sent as a new event again. State saved before alerts existed keeps
its sites' changes as alerted, without event IDs, so those events are not updated. An
outbox page saved by that version is still delivered, but its events do not claim those
records: such an event may be a repeat of an earlier one, so it gets no updates, and
setting it aside leaves the change counted as alerted.

There is no prediction-creation or feature-time watermark: late-completing jobs remain
tracked. A run lock (the template's `set_if_absent`, expiring a few minutes after the
runner's `MAX_ACTION_EXECUTION_TIME`) stops overlapping runs, such as a manual run or a
PubSub redelivery, from overwriting each other's saves. Only one prediction is in flight at a time, so a collection run pages
that one job. A changed environment or project is refused with the names of the
settings that differ.

Each schedule slot has a unique prediction name. Before posting, submission searches for that
name in the project, whatever the model, and adopts a single match, so a POST whose response was lost is
recovered on the next run rather than sent twice. The create POST is never retried, and the
job is recorded only once a prediction ID is in hand; any failure leaves the slot due for the
next run. Multiple predictions with the name stop submission until an operator deletes the
extras.

A page's events are stored in the outbox before delivery. Delivery is at least once: the
Gundi POST is attempted once per run, and if it fails or its response is lost the page stays
in the outbox and is sent again on the next collection, before any new page is read. A rare
duplicate event carries the same `event_details.external_event_id` as the original, so it can
be recognized. Once Gundi acknowledges every event, the page offset advances.

When Gundi answers but does not accept every event, the run fails with a delivery error
that the runner does not hand back to PubSub for redelivery: a redelivery would re-post the
whole page within seconds, accepted events included. The page waits for the next scheduled
collection instead. Failures to reach Gundi at all are still redelivered.

When Gundi refuses a batch and its answer says which events it will not take, the monitor
sends the page once more without them. If Gundi accepts the rest, the refused events are set
aside for good: a rejected event is rejected again every time, so resending it would hold
back its whole page. Set-aside events are not delivered. The run result counts them
(`events_rejected` for the run, `events_rejected_total` for the job) and warnings in the
activity log list every one's `external_event_id` with Gundi's reason. The same list is kept
on the job in the saved state (`set_aside`), so it survives a lost log entry. What a set-aside
event recorded is undone, so a change that only it reported is not counted as alerted and
its next detection still goes out as a new event.

Nothing is set aside, and the page stays whole in the outbox, when the evidence does not
point at the events themselves:

- Gundi refused more than half of the page, or the only event on it. That looks like a
  wrong event type or a connector fault, so the run fails and the events wait for a fix.
- Gundi does not accept the rest of the page on the second attempt.
- The job has already set aside 20 events (`MAX_SET_ASIDE_PER_JOB`) or this page would take
  it past that. A fault spread thinly over many pages is not a few odd events.
- The refusal names no event, or is not about an event's own fields (anything other than
  per-event field errors in a validation answer).

The page budget pauses with a saved offset. Reaching Elasticsearch's 10,000-feature window
marks the job `needs_export`; it is never reported complete, but later scheduled runs
continue. Use a smaller AOI for the prototype. Empty vector results complete normally.
A raster-only result, a changed result ID, or a detection with an invalid polygon or
malformed date, or a prediction deleted in OlmoEarth, marks the job `failed` at the
offending page (no detection is skipped silently) and the run reports the error; the next
scheduled submission proceeds. A prediction that has not finished 3 days after submission
(`MAX_PREDICTION_WAIT`: stalled, or in a status the monitor does not know) is failed the
same way, so the monitor moves on to the next slot. Whenever a job stops (failed,
cancelled, timed out or `needs_export`), collection logs a warning to the portal's activity
log, since the run itself still succeeds. Each run's result describes only the job it
worked on. Upstream
vectorization can itself remove/cap polygons: use an uncapped model and inspect its
sieve/simplification settings for the pilot.

Large-result export and downstream event updates are follow-up work.

## EarthRanger event type

Detections are sent with the event type set in **EarthRanger event type** on the Collect LCC
Events form (default `olmoearth_detection`). There are two ways to set it up:

- **Use an existing event type.** Once the integration is connected to an EarthRanger
  destination, the field lists that site's event types (the EarthRanger integration's
  `list_event_types` reference action, run at the destination). A value can still be typed.
  The event type must take polygon geometry.
- **Create the default one.** Run **Create EarthRanger Event Type** after choosing an event
  category from the destination's list. It adds the "OlmoEarth Detection" event type
  (`olmoearth_detection`, polygon geometry, with the form the events fill, kept in
  `app/actions/default_event_type.json`) to every connected EarthRanger site that lacks it.
  A site that already has an event type with that value is left as it is; the result says
  so, and warns if that type does not take polygons or is inactive. The category must already exist.

The EarthRanger integration does the creating. This connector asks Gundi to run that
integration's `create_event_type` action at each connected EarthRanger site
(`POST /v2/integrations/{id}/actions/create_event_type/execute/`), passing the default
definition and the chosen category. The action runs with the destination's own saved
credentials, which this connector never reads; they need permission to add event types.
When the destination fails, Gundi reports only that it failed: the reason is in the
EarthRanger integration's activity log. The EarthRanger integration type must include the
action in the Gundi environment, or this connector says so and runs nothing.

- **Several destinations.** Every destination is tried, all at the same time. If one fails,
  the action fails and the error says how each destination went. Running it again is safe.
- **Other organizations.** A destination owned by another organization than this
  integration is skipped, and the result says so. Run Create Event Type from the
  EarthRanger integration there. The same goes for a destination whose owner Gundi does
  not give.
- **No answer in time.** The connector waits two minutes for each destination. After that
  the event type may or may not exist; run the action again to find out.

## Code layout

Code every kind of monitor shares lives in `app/olmoearth/` and must not import from
`app/actions/`. Code for one kind of monitor lives in `app/actions/`. Monthly monitors read
OlmoEarth's global change map (`global_monitor.py`); weekly ones submit predictions
(`tasked_monitor.py`). The global monitor is a subclass of the tasked one: it starts its
own jobs, one per land change run, and builds their detections from the run's counts
(`app/olmoearth/land_change.py`); everything else is shared.

- `app/routers/actions.py`: shared HTTP routes for executing Gundi actions.
- `app/actions/configurations.py`: partner form settings and validation.
- `app/actions/handlers.py`: connects Gundi actions to the monitor.
- `app/actions/tasked_monitor.py`: submission, collection, pagination and delivery recovery;
  turns features-search polygons into detections.
- `app/actions/tasked_state.py`: the tasked monitor's ledger (jobs, schedule) and identity.
- `app/actions/global_monitor.py`: the monthly monitor; turns global map polygons into
  detections.
- `app/olmoearth/feedback.py`: an EarthRanger event's answer as OlmoEarth prediction feedback.
- `app/olmoearth/client.py`: OlmoEarth HTTP requests and API payload schemas.
- `app/olmoearth/detection.py`: the `Detection` every source produces, and date parsing.
- `app/olmoearth/change_events.py`: site IDs and the EarthRanger event payload.
- `app/olmoearth/ledger.py`: alerted changes, outbox and thumbnail records.
- `app/actions/event_type.py`: has Gundi run the EarthRanger integration's Create Event Type
  action at each EarthRanger destination.
- `app/olmoearth/delivery.py`: one-shot Gundi delivery and acknowledgement check.
- `app/olmoearth/imagery.py`: before/after satellite thumbnail selection.
- `app/olmoearth/geometry.py`: polygon validation.

Shared runner code in `app/services` comes from the upstream action-runner template and is
unchanged; the connector only calls its existing helpers.

Event preparation works on a copy of the alerted changes. The monitor saves the updated records
in the same write as the page's outbox, which is resent until delivered (events Gundi
rejects are the one thing taken out of it),
and advances the page offset only after delivery. This keeps polygon logic
independent of network and storage while preserving the delivery/checkpoint boundary.

## Verification

Run `pytest` for the full suite, or `pytest app/actions/tests/test_olmoearth.py -q` for
connector contracts. Tests use mocked HTTP and state; no paid predictions or Gundi events
are created. They cover submission recovery by name, real nested result IDs, filtering,
date validation, paging/resumption, interrupted delivery, acknowledgement checks, and
creating or updating one event per change across predictions.

The real-Redis monitor test runs only when `OLMOEARTH_TEST_REDIS_URL` points at a
disposable Redis database, which it flushes; otherwise it skips. For example,
`docker run -d --rm -p 6390:6379 redis:7-alpine`, then
`OLMOEARTH_TEST_REDIS_URL=redis://127.0.0.1:6390/15 pytest`.

For the live pilot, use one small AOI and mining, submit two successive reference dates,
check the actual date-property encoding, then inspect events and repeated polygons in
EarthRanger. Environment, credentials, project/model, actual AOI and the model's date
semantics must be provided before that validation. The older PR's cross-result polling
configuration is replaced by this form; re-register the integration actions and configure
it afresh rather than copying old watermark state.

## Usage
- Fork this repo
- Implement your own actions in `actions/handlers.py`
- Define configurations needed for your actions in `action/configurations.py`
- Or implement a webhooks handler in `webhooks/handlers.py`
- and define configurations needed for your webhooks in `webhooks/configurations.py`
- Optionally, add the `@activity_logger()` decorator in actions to log common events which you can later see in the portal:
    - Action execution started
    - Action execution complete
    - Error occurred during action execution

  A scheduled action that often has nothing to do can pass `on_start=False` and `quiet_when=<function of the result>`. Then a run the function calls idle publishes nothing, and errors are still published.
- Optionally, add the `@webhook_activity_logger()` decorator in the webhook handler to log common events which you can later see in the portal:
    - Webhook execution started
    - Webhook execution complete
    - Error occurred during webhook execution
- Optionally, use  `log_action_activity()` or `log_webhook_activity()` to log custom messages which you can later see in the portal
- The configuration attached to every activity-log event is redacted before publishing (`app/services/redaction.py`): values under secret-looking keys (`password`, `token`, `api_key`, `secret`, ...) and fields your config model declares as `SecretStr`, `Field(format="password")`, `UIOptions(widget="password")` or `Field(writeOnly=True)` are replaced with `**********`, matched by field name or alias and at any depth of nested models. Declare secrets that way and they never reach the portal's activity log in clear, whatever their name. `writeOnly=True` is the declaration that leaves the portal form unchanged: use it for a secret that is not a password input, such as a JSON document of device keys. The failed request and response attached to a failure event (`request_url`, `request_data`, `server_response_body`) are masked by the same key rules, so a rejected password-grant token POST does not carry the password into the log either; secret-looking query parameters quoted in the error text and traceback (an httpx `raise_for_status()` message names the full URL) are masked too.
- For custom activity logs, pass the config model instance as `config_data=config`, or pass `config_data=config.dict(), config_model=type(config)`. A plain dict without a model is redacted by key names and secret value types only; it cannot retain field declarations lost during serialization.
- Optionally, use  `@crontab_schedule()` or `register.py --schedule` to make an action to run on a custom schedule


## Action Examples: 

```python
# actions/configurations.py
from .core import PullActionConfiguration


class PullObservationsConfiguration(PullActionConfiguration):
    lookback_days: int = 10


```

```python
# actions/handlers.py
from app.services.activity_logger import activity_logger, log_activity
from app.services.gundi import send_observations_to_gundi
from app.services.utils import crontab_schedule
from gundi_core.events import LogLevel
from .configurations import PullObservationsConfiguration


@crontab_schedule("0 */4 * * *")  # Run every 4 hours
@activity_logger()
async def action_pull_observations(integration, action_config: PullObservationsConfiguration):
    
    # Add your business logic to extract data here...
    
    # Optionally, log a custom messages to be shown in the portal
    await log_activity(
        integration_id=integration.id,
        action_id="pull_observations",
        level=LogLevel.INFO,
        title="Extracting observations with filter..",
        data={"start_date": "2024-01-01", "end_date": "2024-01-31"},
        config_data=action_config.dict()
    )
    
    # Normalize the extracted data into a list of observations following to the Gundi schema:
    observations = [
        {
            "source": "collar-xy123",
            "type": "tracking-device",
            "subject_type": "puma",
            "recorded_at": "2024-01-24 09:03:00-0300",
            "location": {
                "lat": -51.748,
                "lon": -72.720
            },
            "additional": {
                "speed_kmph": 10
            }
        }
    ]
    
    # Send the extracted data to Gundi
    await send_observations_to_gundi(observations=observations, integration_id=integration.id)

    # The result will be recorded in the portal if using the activity_logger decorator
    return {"observations_extracted": 10}
```


## Webhooks Usage:
This framework provides a way to handle incoming webhooks from external services. You can define a handler function in `webhooks/handlers.py` and define the expected payload schema and configurations in `webhooks/configurations.py`. Several base classes are provided in `webhooks/core.py` to help you define the expected schema and configurations.


### Fixed Payload Schema
If you expect to receive data with a fixed schema, you can define a Pydantic model for the payload and configurations. These models will be used for validating and parsing the incoming data.
```python
# webhooks/configurations.py
import pydantic
from .core import WebhookPayload, WebhookConfiguration


class MyWebhookPayload(WebhookPayload):
    device_id: str
    timestamp: str
    lat: float
    lon: float
    speed_kmph: float


class MyWebhookConfig(WebhookConfiguration):
    custom_setting: str
    another_custom_setting: bool

```
### Webhook Handler
Your webhook handler function must be named webhook_handler and it must accept the payload and config as arguments. The payload will be validated and parsed using the annotated Pydantic model. The config will be validated and parsed using the annotated Pydantic model. You can then implement your business logic to extract the data and send it to Gundi.
```python
# webhooks/handlers.py
from app.services.activity_logger import webhook_activity_logger
from app.services.gundi import send_observations_to_gundi
from .configurations import MyWebhookPayload, MyWebhookConfig


@webhook_activity_logger()
async def webhook_handler(payload: MyWebhookPayload, integration=None, webhook_config: MyWebhookConfig = None):
    # Implement your custom logic to process the payload here...
    
    # If the request is related to an integration, you can use the integration object to access the integration's data
    
    # Normalize the extracted data into a list of observations following to the Gundi schema:
    transformed_data = [
        {
            "source": payload.device_id,
            "type": "tracking-device",
            "recorded_at": payload.timestamp,
            "location": {
                "lat": payload.lat,
                "lon": payload.lon
            },
            "additional": {
                "speed_kmph": payload.speed_kmph
            }
        }
    ]
    await send_observations_to_gundi(
          observations=transformed_data,
          integration_id=integration.id
      )
    
    return {"observations_extracted": 1}
```

### Dynamic Payload Schema
If you expect to receive data with different schemas, you can define a schema per integration using JSON schema. To do that, annotate the payload arg with the `GenericJsonPayload` model, and annotate the webhook_config arg with the `DynamicSchemaConfig` model or a subclass. Then you can define the schema in the Gundi portal, and the framework will build the Pydantic model on runtime based on that schema, to validate and parse the incoming data.
```python
# webhooks/configurations.py
import pydantic
from .core import DynamicSchemaConfig


class MyWebhookConfig(DynamicSchemaConfig):
    custom_setting: str
    another_custom_setting: bool

```
```python
# webhooks/handlers.py
from app.services.activity_logger import webhook_activity_logger
from .core import GenericJsonPayload
from .configurations import MyWebhookConfig


@webhook_activity_logger()
async def webhook_handler(payload: GenericJsonPayload, integration=None, webhook_config: MyWebhookConfig = None):
    # Implement your custom logic to process the payload here...
    return {"observations_extracted": 1}
```


### Simple JSON Transformations
For simple JSON to JSON transformations, you can use the [JQ language](https://jqlang.github.io/jq/manual/#basic-filters) to transform the incoming data. To do that, annotate the webhook_config arg with the `GenericJsonTransformConfig` model or a subclass. Then you can specify the `jq_filter` and the `output_type` (`ev` for event or `obv` for observation) in Gundi.
```python
# webhooks/configurations.py
import pydantic
from .core import WebhookPayload, GenericJsonTransformConfig


class MyWebhookPayload(WebhookPayload):
    device_id: str
    timestamp: str
    lat: float
    lon: float
    speed_kmph: float


class MyWebhookConfig(GenericJsonTransformConfig):
    custom_setting: str
    another_custom_setting: bool


```
```python
# webhooks/handlers.py
import json
import pyjq
from app.services.activity_logger import webhook_activity_logger
from app.services.gundi import send_observations_to_gundi
from .configurations import MyWebhookPayload, MyWebhookConfig


@webhook_activity_logger()
async def webhook_handler(payload: MyWebhookPayload, integration=None, webhook_config: MyWebhookConfig = None):
    # Sample implementation using the JQ language to transform the incoming data
    input_data = json.loads(payload.json())
    transformation_rules = webhook_config.jq_filter
    transformed_data = pyjq.all(transformation_rules, input_data)
    print(f"Transformed Data:\n: {transformed_data}")
    # webhook_config.output_type == "obv":
    response = await send_observations_to_gundi(
        observations=transformed_data,
        integration_id=integration.id
    )
    data_points_qty = len(transformed_data) if isinstance(transformed_data, list) else 1
    print(f"{data_points_qty} data point(s) sent to Gundi.")
    return {"data_points_qty": data_points_qty}
```


### Dynamic Payload Schema with JSON Transformations
You can combine the dynamic schema and JSON transformations by annotating the payload arg with the `GenericJsonPayload` model, and annotating the webhook_config arg with the `GenericJsonTransformConfig` models or their subclasses. Then you can define the schema and the JQ filter in the Gundi portal, and the framework will build the Pydantic model on runtime based on that schema, to validate and parse the incoming data, and apply a [JQ filter](https://jqlang.github.io/jq/manual/#basic-filters) to transform the data.
```python
# webhooks/handlers.py
import json
import pyjq
from app.services.activity_logger import webhook_activity_logger
from app.services.gundi import send_observations_to_gundi
from .core import GenericJsonPayload, GenericJsonTransformConfig


@webhook_activity_logger()
async def webhook_handler(payload: GenericJsonPayload, integration=None, webhook_config: GenericJsonTransformConfig = None):
    # Sample implementation using the JQ language to transform the incoming data
    input_data = json.loads(payload.json())
    filter_expression = webhook_config.jq_filter.replace("\n", ""). replace(" ", "")
    transformed_data = pyjq.all(filter_expression, input_data)
    print(f"Transformed Data:\n: {transformed_data}")
    # webhook_config.output_type == "obv":
    response = await send_observations_to_gundi(
        observations=transformed_data,
        integration_id=integration.id
    )
    data_points_qty = len(transformed_data) if isinstance(transformed_data, list) else 1
    print(f"{data_points_qty} data point(s) sent to Gundi.")
    return {"data_points_qty": data_points_qty}
```


### Hex string payloads
If you expect to receive payloads containing binary data encoded as hex strings (e.g. ), you can use StructHexString, HexStringPayload and HexStringConfig which facilitate validation and parsing of hex strings. The user will define the name of the field containing the hex string and will define the structure of the data in the hex string, using Gundi.
The fields are defined in the hex_format attribute of the configuration, following the [struct module format string syntax](https://docs.python.org/3/library/struct.html#format-strings). The fields will be extracted from the hex string and made available as sub-fields in the data field of the payload. THey will be extracted in the order they are defined in the hex_format attribute.
```python
# webhooks/configurations.py
from app.services.utils import StructHexString
from .core import HexStringConfig, WebhookConfiguration


# Expected data: {"device": "BF170A","data": "6881631900003c20020000c3", "time": "1638201313", "type": "bove"}
class MyWebhookPayload(HexStringPayload, WebhookPayload):
    device: str
    time: str
    type: str
    data: StructHexString

    
class MyWebhookConfig(HexStringConfig, WebhookConfiguration):
    custom_setting: str
    another_custom_setting: bool

"""
Sample configuration in Gundi:
{
    "hex_data_field": "data",
    "hex_format": {
        "byte_order": ">",
        "fields": [
            {
                "name": "start_bit",
                "format": "B",
                "output_type": "int"
            },
            {
                "name": "v",
                "format": "I"
            },
            {
                "name": "interval",
                "format": "H",
                "output_type": "int"
            },
            {
                "name": "meter_state_1",
                "format": "B"
            },
            {
                "name": "meter_state_2",
                "format": "B",
                "bit_fields": [
                    {
                        "name": "meter_batter_alarm",
                        "end_bit": 0,
                        "start_bit": 0,
                        "output_type": "bool"
                    },
                    {
                        "name": "empty_pipe_alarm",
                        "end_bit": 1,
                        "start_bit": 1,
                        "output_type": "bool"
                    },
                    {
                        "name": "reverse_flow_alarm",
                        "end_bit": 2,
                        "start_bit": 2,
                        "output_type": "bool"
                    },
                    {
                        "name": "over_range_alarm",
                        "end_bit": 3,
                        "start_bit": 3,
                        "output_type": "bool"
                    },
                    {
                        "name": "temp_alarm",
                        "end_bit": 4,
                        "start_bit": 4,
                        "output_type": "bool"
                    },
                    {
                        "name": "ee_error",
                        "end_bit": 5,
                        "start_bit": 5,
                        "output_type": "bool"
                    },
                    {
                        "name": "transduce_in_error",
                        "end_bit": 6,
                        "start_bit": 6,
                        "output_type": "bool"
                    },
                    {
                        "name": "transduce_out_error",
                        "end_bit": 7,
                        "start_bit": 7,
                        "output_type": "bool"
                    },
                    {
                        "name": "transduce_out_error",
                        "end_bit": 7,
                        "start_bit": 7,
                        "output_type": "bool"
                    }
                ]
            },
            {
                "name": "r1",
                "format": "B",
                "output_type": "int"
            },
            {
                "name": "r2",
                "format": "B",
                "output_type": "int"
            },
            {
                "name": "crc",
                "format": "B"
            }
        ]
    }
}
"""
# The data extracted from the hex string will be made available as new sub-fields as follows:
"""
{
    "device": "AB1234",
    "time": "1638201313",
    "type": "bove",
    "data": {
        "value": "6881631900003c20020000c3",
        "format_spec": ">BIHBBBBB",
        "unpacked_data": {
            "start_bit": 104,
            "v": 1663873,
            "interval": 15360,
            "meter_state_1": 32,
            "meter_state_2": 2,
            "r1": 0,
            "r2": 0,
            "crc": 195,
            "meter_batter_alarm": True,
            "empty_pipe_alarm": True,
            "reverse_flow_alarm": False,
            "over_range_alarm": False,
            "temp_alarm": False,
            "ee_error": False,
            "transduce_in_error": False,
            "transduce_out_error": False
        }
    }
}
"""
```
Notice: This can also be combined with Dynamic Schema and JSON Transformations. In that case the hex string will be parsed first, adn then the JQ filter can be applied to the extracted data.

### Custom UI for configurations (ui schema)
It's possible to customize how the forms for configurations are displayed in the Gundi portal. 
To do that, use `FieldWithUIOptions` in your models. The `UIOptions` and `GlobalUISchemaOptions` will allow you to customize the appearance of the fields in the portal by setting any of the ["ui schema"](https://rjsf-team.github.io/react-jsonschema-form/docs/api-reference/uiSchema) supported options.

```python
# Example
import pydantic
from app.services.utils import FieldWithUIOptions, GlobalUISchemaOptions, UIOptions
from .core import AuthActionConfiguration, PullActionConfiguration


class AuthenticateConfig(AuthActionConfiguration):
    email: str  # This will be rendered with default widget and settings
    password: pydantic.SecretStr = FieldWithUIOptions(
        ...,
        format="password",
        title="Password",
        description="Password for the Global Forest Watch account.",
        ui_options=UIOptions(
            widget="password",  # This will be rendered as a password input hiding the input
        )
    )
    ui_global_options = GlobalUISchemaOptions(
        order=["email", "password"],  # This will set the order of the fields in the form
    )


class MyPullActionConfiguration(PullActionConfiguration):
    lookback_days: int = FieldWithUIOptions(
        10,
        le=30,
        ge=1,
        title="Data lookback days",
        description="Number of days to look back for data.",
        ui_options=UIOptions(
            widget="range",  # This will be rendered ad a range slider
        )
    )
    force_fetch: bool = FieldWithUIOptions(
        False,
        title="Force fetch",
        description="Force fetch even if in a quiet period.",
        ui_options=UIOptions(
            widget="radio", # This will be rendered as a radio button
        )
    )
    ui_global_options = GlobalUISchemaOptions(
        order=[
            "lookback_days",
            "force_fetch",
        ],
    )
```
