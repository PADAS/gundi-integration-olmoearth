"""A tasked (sub-monthly) monitor: submit predictions, collect their results, deliver.

It reads detections from the features search of each prediction's vector result.
"""

import asyncio
import calendar
import logging
from datetime import date, datetime, time, timedelta, timezone
from typing import Iterable, Optional, Union

from app.olmoearth.change_events import EventContext, event_alert_key, plan_events
from app.olmoearth.client import (
    Feature,
    FeatureSearchRequest,
    KeywordFilter,
    OlmoEarthClient,
    Prediction,
    PredictionSearchRequest,
    PropertyFilter,
    StringFilter,
    is_transient,
)
from app.olmoearth.delivery import GundiDeliveryError, GundiEventSender, GundiRejectedEvents
from app.olmoearth.detection import (
    CHANGE_DATE_PROPERTY,
    Detection,
    InvalidDetectionError,
    parse_change_date,
)
from app.olmoearth.imagery import outline_change, select_thumbnail
from app.olmoearth.ledger import (
    AlertRecord,
    EventUpdate,
    Outbox,
    ThumbnailDelivery,
)
from app.services.activity_logger import LogLevel, log_action_activity
from app.services.errors import (
    IntegrationConnectionError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationError,
    source_status_code,
)
from app.services.retry_policies import is_retryable_failure
from app.services.state import IntegrationStateManager

from .configurations import MAX_IMAGERY_LAG_DAYS, Cadence, PullEventsConfig
from .tasked_state import (
    ACTIVE_JOB_STATUSES,
    RESET_SOURCE,
    STATE_ACTION,
    Job,
    JobStatus,
    MonitorState,
    monitor_identity,
    monitor_schedule,
)

# Elasticsearch's from+size limit for the features search.
RESULT_WINDOW = 10000
FEATURE_PAGE_SIZE = 100
PAGES_PER_POLL = 5
# A prediction still unfinished this long after submission (stalled, or in a status
# the monitor does not know) fails its job, so the monitor moves on to the next slot.
MAX_PREDICTION_WAIT = timedelta(days=3)
# Publishing to the viewer may keep failing transiently until both limits are
# passed; then events go out without the viewer link. Neither is enough alone.
# PubSub redelivers a failed run within seconds to minutes, so a count would be
# spent inside one short outage. Time since the first failure says nothing about
# how often publishing was tried: runs that fail earlier, or a paused
# integration, let it pass with one attempt made.
VIEWER_PUBLISH_WAIT = timedelta(hours=40)
VIEWER_PUBLISH_ATTEMPTS = 10
# Runs in which one event's update may fail transiently before it is dropped; a
# permanent failure drops it at once. The event stays as an earlier run left it. A
# 404 means the event was deleted: its change is no longer updated.
UPDATE_ATTEMPTS = 3
# A job sets aside at most this many events Gundi rejected. Past it the rejections
# are no longer a few odd events, so the page is held instead.
MAX_SET_ASIDE_PER_JOB = 20
# How many set-aside events one activity-log entry names; more go in further entries.
REJECTIONS_PER_LOG_ENTRY = 20
# The action id that collection logs under in the portal.
COLLECT_ACTION = "pull_events"

# A stated lookahead beyond this is taken for something other than months.
MAX_LOOKAHEAD_MONTHS = 120

logger = logging.getLogger(__name__)


def schedule_slot(config: PullEventsConfig, index: int) -> date:
    anchor = config.schedule_start
    if config.cadence == Cadence.WEEKLY:
        return anchor + timedelta(weeks=index)
    # Monthly slots keep the anchor's day, clamped to each month's last day.
    return add_months(anchor, index)


def add_months(day: date, months: int) -> date:
    year, month = divmod(day.year * 12 + day.month - 1 + months, 12)
    month += 1
    return date(year, month, min(day.day, calendar.monthrange(year, month)[1]))


def build_feature_query(
    config: PullEventsConfig, job: Job, offset: int
) -> FeatureSearchRequest:
    return FeatureSearchRequest(
        limit=min(FEATURE_PAGE_SIZE, RESULT_WINDOW - offset),
        offset=offset,
        intersects_geometry=job.area_of_interest,
        property_filters=[
            PropertyFilter(
                property_name="post_change",
                keyword_filter=KeywordFilter(inc=job.selected_types),
            )
        ],
    )


async def _generation(store: IntegrationStateManager, integration_id: str) -> int:
    """How many times the monitor has been reset, as Reset Monitor recorded it."""
    try:
        marker = await store.get_state(integration_id, STATE_ACTION, source_id=RESET_SOURCE)
    except ValueError:
        return 0
    value = marker.get("generation") if isinstance(marker, dict) else None
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


async def reset_monitor(
    store: IntegrationStateManager, integration_id: str, now: datetime
) -> dict:
    """Forget everything saved for the monitor and say what that was.

    The ledger is not loaded through a Monitor: a reset has to work on state the
    settings no longer match, and on state that can no longer be read."""
    generation = await _generation(store, integration_id)
    try:
        raw = await store.get_state(integration_id, STATE_ACTION)
    except ValueError:
        # Saved, but not as JSON: there is something to remove.
        raw = None
    else:
        if not raw:
            return {"status": "nothing_to_reset"}
    try:
        if raw is None:
            raise ValueError("unreadable")
        state = MonitorState.parse_obj(raw)
        generation = max(generation, state.generation)
        forgotten = {
            "project_id": state.identity.get("project_id"),
            "predictions": len(state.jobs),
            # Still running in OlmoEarth; nothing collects their results any more.
            "predictions_in_flight": [
                job.prediction_id for job in state.jobs if job.status in ACTIVE_JOB_STATUSES
            ],
            "changes_alerted": len(state.alerts),
            "events_waiting": len(state.outbox.events) if state.outbox else 0,
            "updates_waiting": len(state.outbox.updates) if state.outbox else 0,
            "thumbnails_waiting": len(state.thumbnails),
        }
    except ValueError:
        forgotten = {"unreadable": True}
    # Counted before the ledger goes, so a run that stops in between never leaves
    # a fresh ledger that would pick up the predictions of before by their names.
    await store.set_state(
        integration_id,
        STATE_ACTION,
        {"generation": generation + 1, "reset_at": now.isoformat()},
        source_id=RESET_SOURCE,
    )
    await store.delete_state(integration_id, STATE_ACTION)
    return {
        "status": "reset",
        "forgotten": forgotten,
        "next_step": "The monitor starts again from its settings. A monthly monitor "
        "reads the newest land change run on the next Collect LCC Events run. A weekly "
        "monitor submits on the next Submit LCC Predictions run; its schedule counts "
        "from the first prediction date on or after today, and every prediction is a "
        "new one.",
    }


def detection_from_feature(
    feature: Feature, job: Job, start_properties: tuple[str, ...] = (CHANGE_DATE_PROPERTY,)
) -> Optional[Detection]:
    """The detection a feature holds if the job monitors it, else None.

    The change date is the first of ``start_properties`` the feature has. Raises
    InvalidDetectionError if a monitored feature has no usable date, ID or geometry.
    """
    properties = feature.properties.dict(exclude_none=True)
    change_type = properties.get("post_change")
    if change_type not in job.selected_types:
        return None
    start = next((properties[name] for name in start_properties if name in properties), None)
    changed = parse_change_date(start)
    if job.changes_since and changed < job.changes_since:
        return None
    if feature.id is None or feature.geometry is None:
        raise InvalidDetectionError(
            f"Detection {feature.id} has no stable feature ID or polygon geometry."
        )
    return Detection(
        id=feature.id,
        geometry=feature.geometry.dict(exclude_none=True),
        change_type=change_type,
        changed_on=changed,
        properties=properties,
    )


def acknowledged_id(ack) -> Optional[str]:
    """The Gundi event ID in one acknowledgement, if it has one."""
    event_id = ack.get("object_id") if isinstance(ack, dict) else None
    return event_id if isinstance(event_id, str) and event_id else None


def event_context(
    job: Job, config: PullEventsConfig, integration_id: str, now: datetime, base_url: str
) -> EventContext:
    viewer_url = None
    if job.viewer_config_id:
        viewer_url = (
            f"{base_url}/viewer/{job.viewer_config_id}?color_by=post_change"
            f"&prediction_ids={job.prediction_id}"
        )
    return EventContext(
        integration_id=integration_id,
        now=now,
        event_type=config.event_type,
        # The model the prediction ran with, which may not be today's.
        model_id=job.model_id or str(config.model_id),
        run_id=job.prediction_id,
        result_id=job.result_id,
        reference_time=job.reference_time,
        viewer_url=viewer_url,
    )



def _service_is_failing(exc: Exception) -> bool:
    """Whether the error says the service is failing, not one result.

    Thumbnails may come from the same service, and trying them now would only
    use up their attempts: a rejected token (401, 403), a rate limit (429), a
    server error or no answer at all.
    """
    if isinstance(exc, IntegrationConnectionError):
        return True
    status = source_status_code(exc) or 0
    return status in (401, 403, 429) or status >= 500


class Monitor:
    def __init__(
        self,
        integration_id: str,
        config: PullEventsConfig,
        api: OlmoEarthClient,
        state_manager: IntegrationStateManager,
        sender: GundiEventSender,
        now: datetime,
    ):
        self.integration_id = integration_id
        self.config = config
        self.api = api
        self.store = state_manager
        self.sender = sender
        self.now = now.astimezone(timezone.utc)
        self.state: MonitorState
        # Events this run updated, for the run summary.
        self.updated = 0
        # Events this run set aside because Gundi rejected them.
        self.rejected = 0
        # What OlmoEarth said about the active prediction when this run asked.
        self.olmoearth_status: Optional[str] = None

    async def _load_state(self, identity: dict) -> Optional[dict]:
        """Read the saved state, or start a new one with this identity; return what
        was saved."""
        raw = await self.store.get_state(self.integration_id, STATE_ACTION)
        if raw:
            self.state = MonitorState.parse_obj(raw)
        else:
            self.state = MonitorState(
                identity=identity,
                generation=await _generation(self.store, self.integration_id),
            )
        return raw

    async def load(self):
        identity = monitor_identity(self.config, self.api.base_url)
        raw = await self._load_state(identity)
        # Only the identity keys still pinned are compared; older state also pinned
        # the area and schedule, which can now change.
        changed = sorted(
            key for key in identity if identity[key] != self.state.identity.get(key)
        )
        if changed:
            raise IntegrationConfigurationError(
                f"Monitor settings changed ({', '.join(changed)}). Environment or project "
                "changes need a new monitor integration to preserve existing jobs and "
                "event identity."
            )
        model = str(self.config.model_id)
        previous = self.state.model_id or self.state.identity.get("model_id") or model
        for job in self.state.jobs:
            # Jobs saved before the model could change ran with the model of then.
            job.model_id = job.model_id or previous
        schedule = monitor_schedule(self.config)
        if raw and self.state.schedule is None:
            # State saved before the area and schedule could change pinned them in
            # the identity; move them to where they live now.
            self.state.schedule = {key: self.state.identity.get(key) for key in schedule}
            for job in self.state.jobs:
                job.area_of_interest = job.area_of_interest or self.state.identity.get(
                    "area_of_interest", self.config.area_of_interest
                )
        self.state.identity = identity
        if self.state.schedule != schedule:
            self._restart_schedule(schedule)
        self.state.model_id = model
        if previous != model:
            # Later predictions use the new model. Jobs already submitted keep theirs,
            # and the alerted changes, the schedule and anything waiting to be sent stay.
            # A change back before the first one was noted is noted from the start.
            earlier = (self.state.model_change or {}).get("previous", previous)
            self.state.model_change = (
                {"previous": earlier, "model": model} if earlier != model else None
            )
            await self.save()
        if self.state.model_change:
            await self._announce_model_change()

    async def _announce_model_change(self):
        """Note the model change in the activity log, once. The change is saved with
        the state first and cleared only after the entry is written, so a run that
        stops in between notes it on the next run instead of never."""
        change = self.state.model_change
        try:
            # Filed under Collect LCC Events, like the monitor's other warnings,
            # whichever action noticed the change.
            await log_action_activity(
                self.integration_id,
                COLLECT_ACTION,
                f"The LCC model changed from {change['previous']} to {change['model']}. "
                "Predictions already submitted finish with the earlier model; later "
                "ones use the new one.",
                level=LogLevel.WARNING,
                data={"previous_model_id": change["previous"], "model_id": change["model"]},
            )
        except Exception:
            # The switch itself is saved; a failed entry must not fail the run. It
            # is tried again on the next run.
            logger.exception(
                "Could not log the model change from %s to %s",
                change["previous"], change["model"],
            )
            return
        self.state.model_change = None
        await self.save()

    def _restart_schedule(self, schedule: dict):
        """Count a new or changed schedule from its first date after both yesterday and
        the last submission, so it never back-fills or sends twice in a day. Kept in
        memory; the next save (a submission, as a rule) stores it."""
        after = self.now.date() - timedelta(days=1)
        if self.state.jobs:
            after = max(after, self.state.jobs[-1].submitted_at.date())
        index = 0
        while schedule_slot(self.config, index) <= after:
            index += 1
        self.state.schedule = schedule
        self.state.next_slot = index

    def _due_slot(self) -> tuple[date, str, bool]:
        """The next prediction date, its name label, and whether it is an extra one.
        A due extra date goes first and leaves the schedule where it was."""
        extra = self.config.extra_prediction_on
        if extra and extra <= self.now.date():
            label = f"extra-{extra.isoformat()}"
            if not any(job.name == self._prediction_name(label) for job in self.state.jobs):
                return extra, label, True
        slot = schedule_slot(self.config, self.state.next_slot)
        return slot, slot.isoformat(), False

    async def _lookahead_months(self, model_id: str) -> Union[int, str]:
        """How many months of imagery after the reference date the model needs, as
        far as OlmoEarth says, or why that is not known: "skipped" when the model
        could not be read, "not_stated" when it does not say, "unreadable" when what
        it says is not a number of months this check can use. Only models built with
        Studio's wizard say; the unit is not documented and was read off a refused
        prediction, whose window ended that many calendar months after its
        reference date."""
        try:
            # One try: the check is a courtesy, and must not hold up the POST with
            # retries. OlmoEarth still refuses what it cannot run.
            model = await self.api.get_model(model_id, attempts=1)
        except IntegrationError as exc:
            logger.warning("Could not read model %s before submitting: %s", model_id, exc)
            return "skipped"
        months = (model.wizard_answers or {}).get("lookahead_duration")
        if months is None or months == 0 and not isinstance(months, bool):
            return "not_stated"
        if isinstance(months, float) and months.is_integer():
            months = int(months)
        if (
            isinstance(months, bool)
            or not isinstance(months, int)
            or not 0 < months <= MAX_LOOKAHEAD_MONTHS
        ):
            logger.warning("Model %s states a lookahead this check cannot use", model_id)
            return "unreadable"
        return months

    async def _require_past_imagery(self, slot: date, model_id: str) -> str:
        """Stop before sending a prediction OlmoEarth would refuse because the
        model's imagery window ends in the future. Nothing is saved, so the same
        prediction date is tried again once the lag is long enough. Returns how the
        check went, for the action's result."""
        months = await self._lookahead_months(model_id)
        if isinstance(months, str):
            return months
        today = self.now.date()
        lag = self.config.imagery_lag_days
        window_end = add_months(slot - timedelta(days=lag), months)
        # The window has to end before today: OlmoEarth compares it with the time
        # of asking, and a model's last observation can run past midnight.
        if window_end < today:
            return "passed"
        # The shortest lag that works differs by a few days from one prediction date
        # to the next, with the lengths of the months in between. This one works for
        # every date: no month is longer than 31 days.
        needed = 31 * months + 1
        advice = (
            f"Set Imagery lag (days) to at least {needed}, or choose a model that only "
            "looks back."
            if needed <= MAX_IMAGERY_LAG_DAYS
            else f"No imagery lag the setting allows (up to {MAX_IMAGERY_LAG_DAYS} days) "
            "is long enough for every prediction date. Choose a model that only looks back."
        )
        raise IntegrationConfigurationError(
            f"The LCC model needs imagery for {months} months after each prediction's "
            f"reference date. With an imagery lag of {lag} days, the prediction for "
            f"{slot.isoformat()} would need imagery up to {window_end.isoformat()}, "
            "which is not yet in the past, and OlmoEarth would refuse it. "
            f"{advice} Nothing was submitted."
        )

    def _prediction_name(self, label: str) -> str:
        # Unique per monitor and slot, so a POST whose outcome was lost is found by
        # name on the next run instead of being sent twice.
        # After a reset the name also carries how often the monitor was reset, so
        # the predictions of before are not found, and collected a second time.
        reset = f"r{self.state.generation}:" if self.state.generation else ""
        return f"gundi:{self.integration_id}:{reset}{label}"

    async def save(self):
        # One value holds the whole ledger, so every save is atomic.
        await self.store.set_state(self.integration_id, STATE_ACTION, self.state.dict())

    async def submit(self) -> dict:
        await self.load()
        if any(j.status in ACTIVE_JOB_STATUSES for j in self.state.jobs):
            return {"status": "waiting_for_existing_prediction"}
        slot, label, is_extra = self._due_slot()
        if slot > self.now.date():
            return {"status": "not_due", "next_prediction_date": slot.isoformat()}
        area = self.config.area_of_interest
        project_id, model_id = str(self.config.project_id), str(self.config.model_id)
        # The reference date precedes the slot by the configured lag, so the imagery
        # the model needs exists: what it looks back on and, for a model that also
        # looks ahead of its reference date, what follows it.
        reference = datetime.combine(
            slot - timedelta(days=self.config.imagery_lag_days), time(), timezone.utc
        ).isoformat()
        name = self._prediction_name(label)
        prediction = await self._find_prediction(name, project_id)
        recovered = prediction is not None
        lookahead_check = None
        if recovered:
            # Sent in an earlier run whose answer was lost, perhaps with the model
            # and the imagery lag of then; the job keeps what the prediction really
            # has, as far as OlmoEarth reports it.
            model_id = str(getattr(prediction, "model_id", None) or model_id)
            sent_for = getattr(prediction, "start_time", None)
            if isinstance(sent_for, str) and sent_for:
                try:
                    # In the form the computed ones have, whatever OlmoEarth's is.
                    reference = (
                        datetime.fromisoformat(sent_for.replace("Z", "+00:00"))
                        .astimezone(timezone.utc)
                        .isoformat()
                    )
                except ValueError:
                    # Still the date it was sent with, in OlmoEarth's own form.
                    reference = sent_for
        if not recovered:
            lookahead_check = await self._require_past_imagery(slot, model_id)
            prediction = await self.api.create_prediction(
                {
                    "name": name,
                    "project_id": project_id,
                    "model_id": model_id,
                    "start_time": reference,
                    "end_time": reference,
                    "geojson": {
                        "type": "FeatureCollection",
                        "features": [
                            {
                                "type": "Feature",
                                "geometry": area,
                                "properties": {
                                    "start_time": reference,
                                    "end_time": reference,
                                },
                            }
                        ],
                    },
                }
            )
        self.state.jobs.append(
            Job(
                name=name,
                submitted_at=self.now,
                prediction_id=prediction.id,
                reference_time=reference,
                model_id=model_id,
                selected_types=self.config.selected_types,
                include_thumbnails=self.config.include_thumbnails,
                area_of_interest=area,
                changes_since=self.config.changes_since,
                viewer_config_id=self.config.viewer_config_id and str(self.config.viewer_config_id),
            )
        )
        if not is_extra:
            self.state.next_slot += 1
        await self.save()
        key = "recovered_prediction_id" if recovered else "submitted_prediction_id"
        result = {
            key: prediction.id,
            "prediction_name": name,
            "reference_date": reference,
            "model_id": model_id,
            "olmoearth_project_url": self._project_url(),
        }
        if lookahead_check:
            result["lookahead_check"] = lookahead_check
        return result

    def _project_url(self, project_id=None) -> str:
        """The project's page in OlmoEarth Studio, where its predictions are listed."""
        return f"{self.api.base_url}/projects/{project_id or self.config.project_id}"

    async def status(self) -> dict:
        """What OlmoEarth says about the latest prediction, without changing anything:
        the ledger is read as saved, nothing is collected, sent or written."""
        raw = await self.store.get_state(self.integration_id, STATE_ACTION)
        state = MonitorState.parse_obj(raw) if raw else None
        # The link follows the project the saved predictions belong to, which a
        # changed setting no longer names.
        project_url = self._project_url(state and state.identity.get("project_id"))
        if state is None or not state.jobs:
            return {"status": "no_prediction_submitted", "olmoearth_project_url": project_url}
        job = next(
            (j for j in state.jobs if j.status in ACTIVE_JOB_STATUSES), state.jobs[-1]
        )
        try:
            prediction = await self.api.get_prediction(job.prediction_id)
            olmoearth_status, detail = prediction.status, prediction.error_message
        except IntegrationBadResponseError as exc:
            if exc.status_code != 404:
                raise
            olmoearth_status, detail = "not_found", "The prediction no longer exists in OlmoEarth."
        waited = self.now - job.submitted_at
        in_flight = job.status in ACTIVE_JOB_STATUSES
        if not in_flight:
            next_step = "Nothing is in flight. Submit LCC Predictions sends the next one when it is due."
        elif olmoearth_status == "completed":
            next_step = "The result is ready. The next Collect LCC Events run reads it and sends the events."
        elif olmoearth_status in ("failed", "cancelled", "not_found"):
            next_step = "The next Collect LCC Events run marks this prediction as stopped."
        else:
            next_step = (
                "OlmoEarth is still working. Collect LCC Events checks again on its next run "
                f"and gives up {MAX_PREDICTION_WAIT.days} days after the submission."
            )
        return {
            "prediction_id": job.prediction_id,
            "prediction_name": job.name,
            "model_id": job.model_id or state.model_id or state.identity.get("model_id"),
            "submitted_at": job.submitted_at.isoformat(),
            "hours_since_submission": round(waited.total_seconds() / 3600, 1),
            "olmoearth_status": olmoearth_status,
            "olmoearth_message": detail,
            "monitor_status": job.status.value,
            "in_flight": in_flight,
            "next_step": next_step,
            "olmoearth_project_url": project_url,
        }

    async def _find_prediction(self, name: str, project_id: str) -> Optional[Prediction]:
        """The prediction with this name, whatever model it was sent with: the name
        is unique per monitor and slot, and the model may have changed since."""
        response = await self.api.search_predictions(
            PredictionSearchRequest(
                project_id=KeywordFilter(eq=project_id),
                name=StringFilter(eq=name),
                limit=2,
            )
        )
        found = response.meta.total
        if found is None:
            found = len(response.records)
        if found > 1:
            raise IntegrationConfigurationError(
                f"{found} predictions are named {name}. Delete all but one in OlmoEarth "
                "before the monitor can continue."
            )
        return response.records[0] if response.records else None

    async def _queue_thumbnails(self, events: list[dict], acknowledgements: list[dict]) -> None:
        """Queue a before and an after attachment for each event Gundi gave an ID."""
        if not getattr(self.api, "has_token", True):
            # Finding and rendering scenes needs an OlmoEarth token; a monthly monitor
            # can run without one.
            await log_action_activity(
                self.integration_id, COLLECT_ACTION,
                f"Satellite attachments skipped for {len(events)} event(s): no OlmoEarth "
                "API token is set for this integration or the connector.",
                level=LogLevel.WARNING,
            )
            return
        missing = 0
        for event, ack in zip(events, acknowledgements):
            event_id = acknowledged_id(ack)
            if not event_id:
                missing += 1
                continue
            # Keep only what scene selection and the file name read; the full event is
            # already delivered.
            details = event["event_details"]
            source = {
                "geometry": event.get("geometry"),
                "event_details": {
                    k: details[k]
                    for k in ("ts_start", "ts_end", "change_outcome")
                    if k in details
                },
            }
            for side in ("before", "after"):
                self.state.thumbnails.append(
                    ThumbnailDelivery(event_id=event_id, event=source, side=side)
                )
        if missing:
            await log_action_activity(
                self.integration_id, COLLECT_ACTION,
                f"{missing} event(s) accepted without an object_id; "
                "satellite attachments unavailable for them.",
                level=LogLevel.WARNING,
            )

    async def _log_set_aside(self, job: Job, refused: list[dict]) -> None:
        """Name every event that was set aside, in as many entries as it takes."""
        try:
            for start in range(0, len(refused), REJECTIONS_PER_LOG_ENTRY):
                listed = refused[start:start + REJECTIONS_PER_LOG_ENTRY]
                await log_action_activity(
                    self.integration_id,
                    COLLECT_ACTION,
                    f"Gundi rejected {len(refused)} event(s) of prediction "
                    f"{job.prediction_id}; they were not delivered. This entry lists "
                    f"{start + 1} to {start + len(listed)} of {len(refused)}.",
                    level=LogLevel.WARNING,
                    data={
                        "job": job.name,
                        "prediction_id": job.prediction_id,
                        "rejected": listed,
                    },
                )
        except Exception:
            # The events are already out of the page; a failed log entry must not
            # fail the run, and this is then the only record of them.
            logger.exception(
                "Could not log the events Gundi rejected for prediction %s: %s",
                job.prediction_id, refused,
            )

    async def _send_without_rejected(
        self, box: Outbox, job: Job, rejected: dict[int, str]
    ) -> tuple[list[dict], list[dict]]:
        """Send the page again without the events Gundi refused.

        Returns the acknowledgements and the refused events. An event Gundi refuses
        is refused again on every run and takes its page with it, so it is dropped,
        but only on evidence that the fault is the event's own: no more than half
        of the page was refused, the job is within MAX_SET_ASIDE_PER_JOB, and Gundi
        accepts the rest. Otherwise this raises,
        box.events is untouched and the page stays whole in the outbox.
        """
        if len(rejected) * 2 > len(box.events):
            # Most or all of a page refused points at the event type or the
            # connector, and a lone event shows nothing either way.
            raise GundiDeliveryError(
                f"Gundi rejected {len(rejected)} of {len(box.events)} event(s) of a page "
                f"of prediction {job.prediction_id}; the page stays in the outbox. "
                f"First reason: {rejected[min(rejected)]}"
            )
        if len(job.set_aside) + len(rejected) > MAX_SET_ASIDE_PER_JOB:
            # The half test sees one page; this one sees a fault spread thinly
            # over many.
            raise GundiDeliveryError(
                f"Gundi rejected {len(rejected)} more event(s) of prediction "
                f"{job.prediction_id}, which already has {len(job.set_aside)} set aside "
                f"(limit {MAX_SET_ASIDE_PER_JOB}); the page stays in the outbox. "
                f"First reason: {rejected[min(rejected)]}"
            )
        kept = [e for index, e in enumerate(box.events) if index not in rejected]
        try:
            # One more POST at most.
            acknowledgements = await self.sender.send(kept)
        except GundiRejectedEvents as again:
            raise GundiDeliveryError(
                f"Gundi rejected {len(rejected)} event(s) of a page of prediction "
                f"{job.prediction_id}, then {len(again.rejected)} more when the rest was "
                "sent again; the page stays in the outbox. First reasons: "
                f"{rejected[min(rejected)]}; {again.rejected[min(again.rejected)]}"
            ) from again
        except Exception as exc:
            if is_retryable_failure(exc):
                # The runner redelivers this run within seconds; a warning on
                # every attempt would only repeat itself.
                raise
            # The failure itself says nothing about the events the first answer
            # blamed, and they are what keeps the page from going through.
            try:
                await log_action_activity(
                    self.integration_id,
                    COLLECT_ACTION,
                    f"Gundi rejected {len(rejected)} event(s) of a page of prediction "
                    f"{job.prediction_id}, and sending the rest again failed; the page "
                    f"stays in the outbox. First reason: {rejected[min(rejected)]}",
                    level=LogLevel.WARNING,
                    data={"job": job.name, "prediction_id": job.prediction_id},
                )
            except Exception:
                logger.exception(
                    "Could not log the rejection that precedes a failed resend for "
                    "prediction %s: %s", job.prediction_id, rejected,
                )
            raise
        refused = [
            {
                "external_event_id": box.events[index]["event_details"].get("external_event_id"),
                "reason": reason,
            }
            for index, reason in sorted(rejected.items())
        ]
        self._take_out_of_alerts([box.events[index] for index in rejected])
        box.events = kept
        return acknowledgements, refused

    def _own_alert(self, event: dict) -> Optional[AlertRecord]:
        """The alert record this event created, or None.

        A record keeps the external_event_id of the event that created it. An event
        from an outbox saved before alerts were kept can share its key with a record
        migrated from the site records, which may stand for an earlier event (it
        could be a repeat, or one of several polygons of the change); it is left as
        it is.
        """
        alert = self.state.alerts.get(event_alert_key(event))
        event_id = event.get("event_details", {}).get("external_event_id")
        if alert and event_id and alert.external_event_id == event_id:
            return alert
        return None

    def _take_out_of_alerts(self, dropped: list[dict]) -> None:
        """Forget the changes that only dropped events alerted.

        Each new event's alert record was saved as if the event would be delivered.
        Without an event behind it, the record would make later runs treat the
        change as alerted and never send it.
        """
        for event in dropped:
            if self._own_alert(event):
                self.state.alerts.pop(event_alert_key(event))

    async def flush_outbox(self) -> list[dict]:
        """Deliver and commit the pending page, if any; return the events it created.

        Delivery is at least once: if the POST fails, or its response is lost, the
        page stays in the outbox and is sent again on the next run. Each event keeps
        its external_event_id, so a rare duplicate is recognizable. The one thing
        ever taken out of a page is events Gundi names as rejected, no more than
        half of the page, once it has accepted the others (see
        _send_without_rejected). Updates go out one at a time after the new events.
        """
        box = self.state.outbox
        if box is None:
            return []
        job = next(j for j in self.state.jobs if j.name == box.job_name)
        created: list[dict] = []
        refused: list[dict] = []
        if box.events:
            try:
                acknowledgements = await self.sender.send(box.events)
            except GundiRejectedEvents as exc:
                acknowledgements, refused = await self._send_without_rejected(
                    box, job, exc.rejected
                )
            created = box.events
            # Keep each new event's Gundi ID, so later runs can update it. An event
            # without its own alert record (saved by an older version) is not
            # tracked: a crash here would resend a batch Gundi already accepted.
            for event, ack in zip(created, acknowledgements):
                alert = self._own_alert(event)
                if alert and (event_id := acknowledged_id(ack)):
                    alert.gundi_event_id = event_id
            if job.include_thumbnails:
                await self._queue_thumbnails(created, acknowledgements)
            box.events = []
            # Recorded on the job in the same save as the delivery, never before it,
            # so the events stay named even if the log entry is never written.
            job.set_aside += refused
            self.rejected += len(refused)
            if box.updates or refused:
                # Before the updates, so a failed update never resends the new events
                # or sets the same events aside twice.
                await self.save()
            if refused:
                await self._log_set_aside(job, refused)
        # Saved after each update, so a run cut off at the runner's deadline does not
        # leave the next run to repeat the same updates and never reach the rest.
        for update in list(box.updates):
            await self._send_update(update)
            box.updates.remove(update)
            await self.save()
        job.offset = box.next_offset
        # A job stopped while its page waited (one a monthly monitor took over from
        # its tasked days) stays stopped.
        if job.status in ACTIVE_JOB_STATUSES:
            job.status = JobStatus.COMPLETE if box.complete else JobStatus.COLLECTING
        self.state.outbox = None
        await self.save()
        return created

    async def _send_update(self, update: EventUpdate) -> None:
        try:
            await self.sender.update(update.event_id, update.changes)
        except Exception as exc:
            update.attempts += 1
            if source_status_code(exc) == 404:
                await self._forget_deleted_event(update.event_id)
                return
            if is_retryable_failure(exc) and update.attempts < UPDATE_ATTEMPTS:
                await self.save()
                # Not left for the runner to redeliver within seconds, which would
                # spend every attempt in one outage: the next scheduled run retries.
                raise GundiDeliveryError(
                    f"Could not update event {update.event_id} ({exc}); the next "
                    "collection tries again."
                ) from exc
            # The alert recorded the new detection when the update was planned. Forget
            # it, so the next detection of the change updates the event again instead
            # of matching what the event never received.
            for alert in self.state.alerts.values():
                if alert.gundi_event_id == update.event_id:
                    alert.change_fingerprint = None
            await self._warn(
                f"Could not update event {update.event_id} after {update.attempts} "
                f"attempts ({exc}); it keeps its earlier details until the change is "
                "found again."
            )
            return
        self.updated += 1

    async def _forget_deleted_event(self, event_id: str) -> None:
        """Stop updating an event that no longer exists downstream.

        Its change stays alerted and is not sent again: someone deleted the event,
        and sending it again would undo that.
        """
        for alert in self.state.alerts.values():
            if alert.gundi_event_id == event_id:
                alert.gundi_event_id = None
        await self._warn(
            f"Event {event_id} no longer exists, so its change is no longer updated "
            "or sent again."
        )

    async def _warn(self, message: str) -> None:
        """A warning in the activity log that cannot fail the run: the update it
        reports is already settled, and a failed write would block the page."""
        try:
            await log_action_activity(
                self.integration_id, COLLECT_ACTION, message, level=LogLevel.WARNING
            )
        except Exception:
            logger.exception("Could not log: %s", message)

    def _job_label(self, job: Job) -> str:
        """What the job reads, as the activity log names it."""
        return f"Prediction {job.prediction_id}"

    async def _stop_job(self, job: Job, status: JobStatus, error: str):
        job.status = status
        job.error = error
        await self.save()
        # A stopped job does not fail the run, so flag it where operators look.
        await log_action_activity(
            self.integration_id,
            COLLECT_ACTION,
            f"{self._job_label(job)} stopped ({status.value}): {error}",
            level=LogLevel.WARNING,
            data={"job": job.name, "prediction_id": job.prediction_id, "status": status.value},
        )

    async def _fail_job(self, job: Job, error: IntegrationError):
        await self._stop_job(job, JobStatus.FAILED, str(error))
        raise error

    async def _publish_to_viewer(self, job: Job, result_id: str) -> None:
        """Add the completed prediction and result to the job's viewer before delivery.

        Events link to the viewer only once it holds the prediction. Transient
        failures stop collection so the next run retries. A permanent failure, or
        at least VIEWER_PUBLISH_ATTEMPTS transient ones over VIEWER_PUBLISH_WAIT,
        drops the job's viewer link rather than its events: the viewer is optional,
        the detections are not.
        """
        try:
            await self._add_to_viewer_locked(job, result_id)
        except IntegrationError as exc:
            job.viewer_publish_failures += 1
            if job.viewer_publish_failed_at is None:
                job.viewer_publish_failed_at = self.now
            waited = self.now - job.viewer_publish_failed_at
            keep_trying = (
                waited < VIEWER_PUBLISH_WAIT
                or job.viewer_publish_failures < VIEWER_PUBLISH_ATTEMPTS
            )
            if is_transient(exc) and keep_trying:
                await self.save()
                raise
            await log_action_activity(
                self.integration_id,
                COLLECT_ACTION,
                f"Could not publish prediction {job.prediction_id} to viewer "
                f"{job.viewer_config_id}: {exc}. Its events are sent without a viewer link.",
                level=LogLevel.WARNING,
                data={"job": job.name, "prediction_id": job.prediction_id,
                      "viewer_config_id": job.viewer_config_id},
            )
            # The caller saves the job as it starts collecting.
            job.viewer_config_id = None

    async def _add_to_viewer_locked(self, job: Job, result_id: str) -> None:
        lock = self.store.db_client.lock(
            f"{STATE_ACTION}:viewer:{self.api.base_url}:{job.viewer_config_id}",
            timeout=180,
            blocking=True,
            blocking_timeout=10,
        )
        if not await lock.acquire():
            raise IntegrationConnectionError(
                "Another monitor is updating this viewer; retry collection."
            )
        try:
            await asyncio.wait_for(
                self.api.add_to_viewer(job.viewer_config_id, job.prediction_id, result_id),
                timeout=150,
            )
        except asyncio.TimeoutError as exc:
            raise IntegrationConnectionError(
                "Publishing the prediction to the viewer timed out; retry collection."
            ) from exc
        finally:
            await lock.release()

    async def _ready_for_paging(self, job: Job) -> bool:
        """Advance the active job from its prediction; True once it has a result to page."""
        try:
            prediction = await self.api.get_prediction(job.prediction_id)
            self.olmoearth_status = prediction.status
        except IntegrationBadResponseError as exc:
            if exc.status_code == 404:
                await self._fail_job(
                    job,
                    IntegrationBadResponseError(
                        f"Prediction {job.prediction_id} no longer exists in OlmoEarth.",
                        status_code=404,
                    ),
                )
            raise
        if prediction.status in {"failed", "cancelled"}:
            await self._stop_job(
                job, JobStatus.FAILED, prediction.error_message or prediction.status
            )
            return False
        if prediction.status != "completed":
            waited = self.now - job.submitted_at
            if waited > MAX_PREDICTION_WAIT:
                await self._stop_job(
                    job,
                    JobStatus.FAILED,
                    f"Prediction did not finish within {MAX_PREDICTION_WAIT.days} days "
                    f"(last status: {prediction.status}).",
                )
            return False
        if prediction.result is None or "mvt" not in prediction.result.file_formats:
            await self._fail_job(
                job,
                IntegrationConfigurationError(
                    "Completed prediction has no vector result. Use an LCC model configured with vectorization."
                ),
            )
        if job.result_id is not None and job.result_id != prediction.result.id:
            await self._fail_job(
                job,
                IntegrationBadResponseError(
                    "Prediction result changed while paging; earlier pages came from a different result."
                ),
            )
        if job.result_id is None or job.status != JobStatus.COLLECTING:
            if job.viewer_config_id:
                await self._publish_to_viewer(job, prediction.result.id)
            job.result_id = prediction.result.id
            job.status = JobStatus.COLLECTING
            await self.save()
        return True

    def _event_context(self, job: Job) -> EventContext:
        return event_context(job, self.config, self.integration_id, self.now, self.api.base_url)

    def _detection(self, feature: Feature, job: Job) -> Optional[Detection]:
        return detection_from_feature(feature, job)

    async def _start_next_job(self) -> None:
        """Start a job the monitor finds for itself. A tasked monitor's jobs come
        from submit() instead."""

    async def _read_page(self, job: Job) -> Optional[tuple[Iterable[Detection], int, bool]]:
        """The detections of the job's next page, how many records the page read and
        whether it was the last; None if the job stopped instead."""
        if job.offset >= RESULT_WINDOW:
            await self._stop_job(
                job,
                JobStatus.NEEDS_EXPORT,
                "Result reaches the 10,000-feature search window; completeness requires an export or a smaller AOI.",
            )
            return None
        query = build_feature_query(self.config, job, job.offset)
        response = await self.api.search_features(job.result_id, query)
        if response.meta.total is not None and response.meta.total > RESULT_WINDOW:
            await self._stop_job(
                job,
                JobStatus.NEEDS_EXPORT,
                "Result exceeds the feature search window; use a smaller AOI or export.",
            )
            return None
        detections = (
            detection
            for feature in response.records
            if (detection := self._detection(feature, job))
        )
        # A short page proves exhaustion. ES totals can be lower bounds at 10,000.
        return detections, len(response.records), len(response.records) < query.limit

    async def _collect_page(self, job: Job) -> list[dict]:
        """Read, stage and deliver one page; return the events sent."""
        page = await self._read_page(job)
        if page is None:
            return []
        detections, read, complete = page
        # A working copy: an invalid page leaves the committed alerts untouched.
        alerts = {key: record.copy(deep=True) for key, record in self.state.alerts.items()}
        context = self._event_context(job)
        try:
            events, updates = plan_events(detections, context, alerts)
        except InvalidDetectionError as exc:
            # Never skip a detection silently: stop the job at this page.
            await self._stop_job(job, JobStatus.FAILED, f"At offset {job.offset}: {exc}")
            raise
        # The alerts are saved with the outbox, which is resent until delivered, so
        # they cannot run ahead of what is sent. An event set aside because Gundi
        # rejected it is taken back out of them (_take_out_of_alerts).
        self.state.alerts = alerts
        self.state.outbox = Outbox(
            job_name=job.name,
            events=events,
            updates=updates,
            next_offset=job.offset + read,
            complete=complete,
        )
        if events or updates:
            # Persist the payload before sending; a page with nothing to send is
            # committed directly by flush_outbox.
            await self.save()
        return await self.flush_outbox()

    async def _deliver_thumbnail(self, item: ThumbnailDelivery) -> None:
        if item.selection is None:
            item.selection = await select_thumbnail(self.api, item.event, item.side, self.now)
            # Persist the chosen scene so a retry renders the same one.
            await self.save()
        if item.selection is None:
            await log_action_activity(
                self.integration_id, COLLECT_ACTION,
                f"No suitable {item.side} satellite scene for event {item.event_id}.",
                level=LogLevel.WARNING,
            )
            return
        data = await self.api.render_thumbnail(item.selection["query"])
        try:
            # Off the event loop: decoding and encoding the image is CPU work.
            data = await asyncio.to_thread(
                outline_change,
                data, item.selection["query"]["bbox"], item.event["geometry"]["geometry"]
            )
        except Exception:
            # The image is still evidence without its outline.
            logger.exception("Could not outline the change on thumbnail %s", item.event_id)
        await self.sender.attach(item.event_id, item.selection["filename"], data)

    async def deliver_thumbnails(self) -> int:
        """Try up to four queued thumbnails; return how many were tried."""
        # Bound work per poll. Persist each completed side independently of events.
        batch = self.state.thumbnails[:4]
        for item in batch:
            retry = False
            try:
                await asyncio.wait_for(self._deliver_thumbnail(item), timeout=90)
            except Exception:
                item.attempts += 1
                retry = item.attempts < 3
                await log_action_activity(
                    self.integration_id, COLLECT_ACTION,
                    f"Satellite attachment {item.side} for event {item.event_id} failed "
                    f"(attempt {item.attempts}/3)." +
                    (" Giving up; event remains delivered." if item.attempts >= 3 else " Will retry."),
                    level=LogLevel.WARNING,
                )
            # Remove only now: _deliver_thumbnail saves state while the item is queued.
            self.state.thumbnails.remove(item)
            if retry:
                self.state.thumbnails.append(item)
            await self.save()
        return len(batch)

    async def collect(self) -> dict:
        self.rejected = self.updated = 0
        self.olmoearth_status = None
        await self.load()
        pending = self.state.outbox and self.state.outbox.job_name
        sent = list(await self.flush_outbox())
        unstarted = None
        try:
            await self._start_next_job()
        except (
            IntegrationConfigurationError,
            IntegrationBadResponseError,
            IntegrationConnectionError,
        ) as exc:
            # Raised once the run has done what it can: a job already started is
            # still read, and thumbnails of events already sent still go out.
            if _service_is_failing(exc):
                raise
            unstarted = exc
        pages = 0
        # submit() never starts a prediction while another is active, so there is
        # at most one job to collect.
        job = next((j for j in self.state.jobs if j.status in ACTIVE_JOB_STATUSES), None)
        try:
            if job and await self._ready_for_paging(job):
                while pages < PAGES_PER_POLL and job.status == JobStatus.COLLECTING:
                    sent += await self._collect_page(job)
                    pages += 1
        except (
            IntegrationConfigurationError,
            IntegrationBadResponseError,
            IntegrationConnectionError,
        ) as exc:
            # A result that could not be read, like a job that could not start, is
            # raised after the thumbnails of events already sent have gone out.
            if _service_is_failing(exc):
                raise
            unstarted = unstarted or exc
        try:
            thumbnails_tried = await self.deliver_thumbnails()
        except Exception as exc:
            # The error held back is the one to report: it stopped the reading.
            if unstarted:
                raise unstarted from exc
            raise
        if unstarted:
            raise unstarted
        # A job the opening flush finished is no longer active, but this run worked on it.
        worked_on = job or next((j for j in self.state.jobs if j.name == pending), None)
        return {
            "events_sent": len(sent),
            "events_updated": self.updated,
            # This run only, like events_sent; the job keeps its own total.
            "events_rejected": self.rejected,
            "thumbnails_attempted": thumbnails_tried,
            "thumbnails_pending": len(self.state.thumbnails),
            "pages_read": pages,
            "known_changes": len(self.state.alerts),
            # Only the job this run worked on, so log entries stay short as history grows.
            "job": worked_on and {
                "prediction_id": worked_on.prediction_id,
                "model_id": worked_on.model_id,
                "status": worked_on.status.value,
                # What OlmoEarth said when this run asked; empty if it did not ask.
                "olmoearth_status": self.olmoearth_status,
                "olmoearth_project_url": self._project_url(),
                "offset": worked_on.offset,
                "events_rejected_total": len(worked_on.set_aside),
                "error": worked_on.error,
            },
        }
