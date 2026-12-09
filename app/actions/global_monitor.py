"""A monthly monitor: read OlmoEarth's global land change map for the monitor's area.

OlmoEarth runs the land change model over the whole world each month and publishes
the result as a new Prediction Result. The deployment names the current one in
OLMOEARTH_GLOBAL_RESULT_ID. A monthly monitor submits nothing: each new result
becomes a job, read page by page like a tasked monitor's prediction, and everything
from there (alerted changes, the outbox, updates, thumbnails) is the tasked
monitor's own code.
"""

from dataclasses import replace
from typing import Optional

from app import settings
from app.olmoearth.change_events import EventContext
from app.olmoearth.client import Feature
from app.olmoearth.detection import Detection, InvalidDetectionError, parse_change_date
from app.services.errors import IntegrationBadResponseError, IntegrationConfigurationError

from .tasked_monitor import Monitor, _generation
from .tasked_state import ACTIVE_JOB_STATUSES, STATE_ACTION, Job, JobStatus, MonitorState

# Marks a monitor's saved state as a monthly one, so state a tasked monitor saved is
# never read as if it were.
GLOBAL_SOURCE = "global_land_change"
# The events' model_id: the global map's model is not named on its result.
GLOBAL_MODEL = "olmoearth-global-land-change"
# Where the global map's polygons keep the change's dates, as Studio's Land Change
# page reads them: the start is the change's onset, or failing that the start of its
# window; the end is the end of its window.
CHANGE_START_PROPERTIES = ("change_onset_time", "oe_start_time")
CHANGE_END_PROPERTY = "oe_end_time"


def global_detection_from_feature(feature: Feature, job: Job) -> Optional[Detection]:
    """The detection a global map polygon holds if the job monitors it, else None.

    The change window goes into ``ts_start``/``ts_end``, where a tasked result keeps
    it, so events and thumbnails read the same properties from either kind.
    """
    raw = feature.properties.dict(exclude_none=True)
    change_type = raw.get("post_change")
    if change_type not in job.selected_types:
        return None
    start = next((raw[name] for name in CHANGE_START_PROPERTIES if raw.get(name)), None)
    changed = parse_change_date(start)
    if job.changes_since and changed < job.changes_since:
        return None
    if feature.id is None or feature.geometry is None:
        raise InvalidDetectionError(
            f"Detection {feature.id} has no stable feature ID or polygon geometry."
        )
    # pre_change lists everything a change lost; the event form's fields are text.
    properties = {
        name: ", ".join(map(str, value)) if isinstance(value, list) else value
        for name, value in raw.items()
    }
    properties["ts_start"] = changed.isoformat()
    if raw.get(CHANGE_END_PROPERTY):
        properties["ts_end"] = parse_change_date(raw[CHANGE_END_PROPERTY]).isoformat()
    return Detection(
        id=feature.id,
        geometry=feature.geometry.dict(exclude_none=True),
        change_type=change_type,
        changed_on=changed,
        properties=properties,
    )


def current_result_id() -> str:
    result_id = settings.OLMOEARTH_GLOBAL_RESULT_ID
    if not result_id:
        raise IntegrationConfigurationError(
            "No global land change result is set for this deployment "
            "(OLMOEARTH_GLOBAL_RESULT_ID), so monthly monitors have nothing to read."
        )
    return result_id


class GlobalMonitor(Monitor):
    async def load(self):
        raw = await self.store.get_state(self.integration_id, STATE_ACTION)
        identity = {"base_url": self.api.base_url, "source": GLOBAL_SOURCE}
        if raw:
            self.state = MonitorState.parse_obj(raw)
        else:
            self.state = MonitorState(
                identity=identity,
                generation=await _generation(self.store, self.integration_id),
            )
        if self.state.identity != identity:
            raise IntegrationConfigurationError(
                "This monitor's saved progress is from a monitor that submitted its own "
                "predictions, or from another OlmoEarth environment. Run Reset Monitor "
                "to start it again as a monthly monitor."
            )

    async def submit(self) -> dict:
        # Nothing to submit: OlmoEarth publishes the global map itself. Quiet, like
        # any submit run with nothing to do (handlers.submit_was_idle).
        return {"status": "not_used_for_monthly"}

    def _project_url(self, project_id=None) -> str:
        """The global map on Studio's Land Change page."""
        return self._land_change_url(settings.OLMOEARTH_GLOBAL_RESULT_ID)

    def _land_change_url(self, result_id: Optional[str]) -> str:
        # Studio serves its pages from the API's own origin. The page needs a login
        # while the global result is private.
        query = f"?prediction_result={result_id}" if result_id else ""
        return f"{self.api.base_url}/land-change{query}"

    def _event_context(self, job: Job) -> EventContext:
        # Each event links to its change on the Land Change page, in the result it
        # was found in.
        return replace(
            super()._event_context(job), land_change_url=self._land_change_url(job.result_id)
        )

    def _detection(self, feature: Feature, job: Job) -> Optional[Detection]:
        return global_detection_from_feature(feature, job)

    async def _start_next_job(self) -> None:
        """Make the current global result a job, once, after any earlier one is read.

        A new monitor starts from the current result, as a new tasked monitor starts
        from its next prediction. Each result looks back over the same years, so the
        changes a later one finds again update their first events.
        """
        result_id = current_result_id()
        if any(job.status in ACTIVE_JOB_STATUSES for job in self.state.jobs):
            return
        if any(job.result_id == result_id for job in self.state.jobs):
            return
        try:
            result = await self.api.get_prediction_result(result_id)
        except IntegrationBadResponseError as exc:
            if exc.status_code in (403, 404):
                raise IntegrationConfigurationError(
                    f"The global land change result {result_id} does not exist, or the "
                    "OlmoEarth token cannot read it. Check OLMOEARTH_GLOBAL_RESULT_ID and "
                    "the token."
                ) from exc
            raise
        if "mvt" not in result.file_formats:
            raise IntegrationConfigurationError(
                f"The global land change result {result_id} has no polygons to read."
            )
        times = result.result_metadata
        self.state.jobs.append(
            Job(
                name=f"global:{result_id}",
                submitted_at=self.now,
                prediction_id=result.prediction_id or result_id,
                reference_time=(times and times.end_datetime) or self.now.isoformat(),
                model_id=GLOBAL_MODEL,
                selected_types=self.config.selected_types,
                include_thumbnails=self.config.include_thumbnails,
                area_of_interest=self.config.area_of_interest,
                changes_since=self.config.changes_since,
                result_id=result_id,
                status=JobStatus.COLLECTING,
            )
        )
        await self.save()

    async def _ready_for_paging(self, job: Job) -> bool:
        # A published result is complete; there is no prediction to wait for.
        self.olmoearth_status = "completed"
        return job.status == JobStatus.COLLECTING

    async def status(self) -> dict:
        """Which global result the monitor is on, without changing anything."""
        raw = await self.store.get_state(self.integration_id, STATE_ACTION)
        state = MonitorState.parse_obj(raw) if raw else None
        current = settings.OLMOEARTH_GLOBAL_RESULT_ID
        job = state and next(
            (j for j in reversed(state.jobs) if j.result_id == current), None
        )
        if not current:
            next_step = "No global result is set for this deployment."
        elif job is None:
            next_step = "The next Collect LCC Events run starts reading the current result."
        elif job.status in ACTIVE_JOB_STATUSES:
            next_step = "Collect LCC Events is reading the current result."
        elif job.status != JobStatus.COMPLETE:
            next_step = (
                f"Reading the current result stopped ({job.status.value}): {job.error} "
                "It is not read again; the next month's result is read once it is published."
            )
        else:
            next_step = "The current result is read. The next month's result is read once it is published."
        return {
            "global_result_id": current,
            "monitor_status": job.status.value if job else None,
            "offset": job.offset if job else 0,
            "error": job.error if job else None,
            "results_read": len(state.jobs) if state else 0,
            "next_step": next_step,
            "olmoearth_land_change_url": self._project_url(),
        }
