"""A monthly monitor: read OlmoEarth's global land change map for the monitor's area.

OlmoEarth runs the land change model over the whole world each month and publishes
the map on its public CDN as a dated run (land_change.py). A monthly monitor submits
nothing: it looks for the newest run, and each run it has not read becomes a job.
The job's detections come from the run's counts of changed pixels in the monitor's
area; everything from there (alerted changes, the outbox, updates, thumbnails) is
the tasked monitor's own code.
"""

from dataclasses import replace
from datetime import datetime, timezone
from typing import Iterable, Optional

from app import settings
from app.olmoearth import land_change
from app.olmoearth.change_events import SITE_PRECISION, EventContext, geohash_bounds
from app.olmoearth.detection import Detection
from app.olmoearth.ledger import AlertRecord, alert_key
from app.services.errors import IntegrationBadResponseError, IntegrationConfigurationError

from . import tasked_monitor
from .tasked_monitor import Monitor
from .tasked_state import ACTIVE_JOB_STATUSES, STATE_ACTION, Job, JobStatus, MonitorState

# Marks a monitor's saved state as a monthly one, so state a tasked monitor saved is
# never read as if it were.
GLOBAL_SOURCE = "global_land_change"
# The events' model_id: the global map's model is not named on its runs.
GLOBAL_MODEL = "olmoearth-global-land-change"
# Names a monthly monitor's own jobs, one per land change run. Jobs of a tasked
# monitor it took over (_take_over_tasked_state) keep their prediction names.
RUN_JOB_PREFIX = "land-change:"
MOVED_ERROR = "Stopped when this monitor moved to OlmoEarth's global land change map."


# How a run that will not become readable answers: its folder or a counts file is
# gone. Any other status may pass, so the read is tried again.
RUN_GONE_STATUSES = (None, 403, 404)
# Collect runs in a row that find a job's run gone before the job is stopped: a day
# of scheduled runs, so a CDN fault, a manifest being republished or a deployment's
# mistake does not cost every monitor the run.
RUN_READ_ATTEMPTS = 6
_POSITION_SITE = f"gh{SITE_PRECISION}"


def _position_cell(key: str) -> Optional[tuple[tuple[float, float, float, float], str]]:
    """The cell and change type of an alert keyed by position, or None for another."""
    scheme, _, rest = key.partition(":")
    cell, _, change_type = rest.partition(":")
    if scheme != _POSITION_SITE or len(cell) != SITE_PRECISION or not change_type:
        return None
    try:
        return geohash_bounds(cell), change_type
    except ValueError:
        return None


def _sent_at(record: AlertRecord) -> datetime:
    # Records from the oldest saved states may carry a time without a zone.
    at = record.first_sent_at
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def keyed_by_tile(alerts: dict[str, AlertRecord]) -> dict[str, AlertRecord]:
    """Alerts keyed by position, keyed as the global map's detections are.

    A tasked monitor's alert is keyed by its polygon's position (a geohash cell) and
    the tasked model's change name; a global detection by its tiles and the map's
    name. Each such alert moves to the map's name for its change and to the tile its
    cell is in, so the map's detection of the change there updates the event the
    tasked monitor sent. A cell on a tile edge is in up to four tiles, and the alert
    is kept under each, since the change may be in any of them. Where two alerts
    land on one tile, the earlier event that can be updated stays.
    """
    moved: dict[str, AlertRecord] = {}
    by_age = sorted(
        alerts.items(), key=lambda item: (item[1].gundi_event_id is None, _sent_at(item[1]))
    )
    for key, record in by_age:
        position = _position_cell(key)
        if position is None:
            moved.setdefault(key, record)
            continue
        (west, south, east, north), change_type = position
        wanted = land_change.LEGACY_CHANGE_TYPES.get(change_type, change_type)
        # Just inside the cell: an edge it shares with a tile is not in the next tile.
        inset = 1e-9
        west, south, east, north = west + inset, south + inset, east - inset, north - inset
        corners = ((west, south), (west, north), (east, south), (east, north))
        for site in sorted({land_change.site_at(lon, lat) for lon, lat in corners}):
            moved.setdefault(alert_key(site, wanted), record.copy(deep=True))
    return moved


def run_jobs(state: MonitorState) -> list[Job]:
    """The jobs that read land change runs, oldest first."""
    return [job for job in state.jobs if job.name.startswith(RUN_JOB_PREFIX)]


async def current_run() -> land_change.LandChangeRun:
    """The run monitors read: the pinned one, else the newest published."""
    return await land_change.find_run(
        settings.OLMOEARTH_LAND_CHANGE_URL, settings.OLMOEARTH_LAND_CHANGE_RUN
    )


class GlobalMonitor(Monitor):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # A run's detections in the monitor's area, read once per collect run.
        self._detections: dict[str, list[Detection]] = {}

    async def load(self):
        identity = {"base_url": self.api.base_url, "source": GLOBAL_SOURCE}
        await self._load_state(identity)
        saved = self.state.identity
        if saved == identity:
            return
        if saved.get("source") is None and saved.get("base_url") == identity["base_url"]:
            await self._take_over_tasked_state(identity)
            return
        raise IntegrationConfigurationError(
            "This monitor's saved progress is from another OlmoEarth environment. Run "
            "Reset Monitor to start it again as a monthly monitor."
        )

    async def _take_over_tasked_state(self, identity: dict) -> None:
        """Carry on from a monthly monitor saved when it submitted its own predictions.

        Its alerted changes stay, and are keyed to the map's tiles and change names
        once any page waiting to be delivered has gone out (flush_outbox), so the
        map's detection of a change it already sent updates that event instead of
        creating a second one; queued thumbnails stay too. A prediction it was
        waiting for or reading is stopped: nothing collects it any more.
        """
        stopped = [job for job in self.state.jobs if job.status in ACTIVE_JOB_STATUSES]
        for job in stopped:
            job.status, job.error = JobStatus.FAILED, MOVED_ERROR
        self.state.identity = identity
        await self.save()
        message = (
            "This monthly monitor now reads OlmoEarth's global land change map instead of "
            "submitting predictions. Its events, deliveries waiting to be sent and "
            "thumbnails are kept. A change it already sent is updated, not sent again, "
            "where the map finds the same kind of change in the same place."
        )
        if stopped:
            message += " No longer collected: prediction(s) " + ", ".join(
                job.prediction_id for job in stopped
            ) + "."
        await self._warn(message)

    async def flush_outbox(self) -> list[dict]:
        created = await super().flush_outbox()
        # Alerts a tasked monitor keyed by position move to the map's tiles. Only
        # with no page waiting: a page finds its alerts by the keys it was built
        # with, and its new events get their Gundi IDs as it is delivered.
        if any(_position_cell(key) for key in self.state.alerts):
            self.state.alerts = keyed_by_tile(self.state.alerts)
            await self.save()
        return created

    def _job_label(self, job: Job) -> str:
        return f"Land change run {job.result_id}"

    async def submit(self) -> dict:
        # Nothing to submit: OlmoEarth publishes the global map itself. Quiet, like
        # any submit run with nothing to do (handlers.submit_was_idle).
        return {"status": "not_used_for_monthly"}

    def _project_url(self, _project_id=None) -> str:
        """The run the monitor read last, on Studio's Land Change page."""
        jobs = run_jobs(self.state) if hasattr(self, "state") else []
        return self._land_change_url(jobs[-1].result_id if jobs else None)

    def _land_change_url(self, run_id: Optional[str]) -> str:
        # Studio serves its pages from the API's own origin.
        query = f"?run={run_id}" if run_id else ""
        return f"{self.api.base_url}/land-change{query}"

    def _event_context(self, job: Job) -> EventContext:
        # Each event links to its change on the Land Change page, in the run it was
        # found in.
        return replace(
            super()._event_context(job), land_change_url=self._land_change_url(job.result_id)
        )

    async def _start_next_job(self) -> None:
        """Make the newest run a job, once, after any earlier one is read.

        A new monitor starts from the newest run, as a new tasked monitor starts from
        its next prediction. Each run looks back over the same years, so the changes
        a later one finds again update their first events.
        """
        if any(job.status in ACTIVE_JOB_STATUSES for job in self.state.jobs):
            return
        run = await current_run()
        if any(job.result_id == run.id for job in run_jobs(self.state)):
            return
        # Before the run becomes a job, so an area too large to read says so here
        # instead of failing every read of it.
        land_change.check_area(self.config.area_of_interest)
        self.state.jobs.append(
            Job(
                name=f"{RUN_JOB_PREFIX}{run.id}",
                submitted_at=self.now,
                prediction_id=run.id,
                reference_time=run.run_date.isoformat(),
                model_id=GLOBAL_MODEL,
                # "Select all" means every change the map holds: its legend has
                # names the form's list, the tasked model's, does not.
                selected_types=[land_change.EVERY_CHANGE_TYPE]
                if self.config.select_all_types
                else self.config.selected_types,
                include_thumbnails=self.config.include_thumbnails,
                area_of_interest=self.config.area_of_interest,
                changes_since=self.config.changes_since,
                result_id=run.id,
                status=JobStatus.COLLECTING,
            )
        )
        await self.save()

    async def _ready_for_paging(self, job: Job) -> bool:
        # A published run is complete; there is nothing to wait for.
        self.olmoearth_status = "completed"
        return job.status == JobStatus.COLLECTING

    async def _run_detections(self, job: Job) -> list[Detection]:
        if job.result_id not in self._detections:
            base_url = settings.OLMOEARTH_LAND_CHANGE_URL
            run = await land_change.find_run(base_url, job.result_id)
            self._detections[job.result_id] = await land_change.read_detections(
                base_url,
                run,
                job.area_of_interest or self.config.area_of_interest,
                job.selected_types,
                job.changes_since,
            )
        return self._detections[job.result_id]

    async def _read_page(self, job: Job) -> Optional[tuple[Iterable[Detection], int, bool]]:
        try:
            detections = await self._run_detections(job)
        except (IntegrationConfigurationError, IntegrationBadResponseError) as exc:
            if (
                isinstance(exc, IntegrationBadResponseError)
                and exc.status_code not in RUN_GONE_STATUSES
            ):
                raise
            # The run was withdrawn or cannot be read, or the job's area is too
            # large. It may yet be put right, so the job is stopped only once that
            # has lasted RUN_READ_ATTEMPTS runs. Stopped, so the next run is read:
            # while a job is active no other starts, and every run looks back over
            # the same years.
            job.read_failures += 1
            if job.read_failures < RUN_READ_ATTEMPTS:
                await self.save()
                raise
            await self._stop_job(job, JobStatus.FAILED, exc.message)
            return None
        job.read_failures = 0
        page = detections[job.offset : job.offset + tasked_monitor.FEATURE_PAGE_SIZE]
        return page, len(page), job.offset + len(page) >= len(detections)

    async def status(self) -> dict:
        """Which run the monitor is on, without changing anything."""
        raw = await self.store.get_state(self.integration_id, STATE_ACTION)
        state = MonitorState.parse_obj(raw) if raw else None
        # A tasked monitor's jobs, until a collect run takes its state over, are not
        # runs this monitor read.
        jobs = run_jobs(state) if state else []
        run, next_step = None, None
        try:
            run = await current_run()
        except IntegrationConfigurationError as exc:
            next_step = exc.message
        job = run and next((j for j in reversed(jobs) if j.result_id == run.id), None)
        reading = next((j for j in jobs if j.status in ACTIVE_JOB_STATUSES), None)
        if reading and reading is not job:
            # A newer run waits until the one being read is finished.
            job = reading
            next_step = (
                f"Collect LCC Events is still reading run {reading.result_id}; "
                + (f"run {run.id} is read after it." if run else "it carries on.")
            )
        elif run is None:
            pass
        elif job is None:
            next_step = "The next Collect LCC Events run starts reading the newest run."
        elif job.status in ACTIVE_JOB_STATUSES:
            next_step = "Collect LCC Events is reading the newest run."
        elif job.status != JobStatus.COMPLETE:
            next_step = (
                f"Reading the newest run stopped ({job.status.value}): {job.error} "
                "It is not read again; the next run is read once it is published."
            )
        else:
            next_step = "The newest run is read. The next run is read once it is published."
        return {
            "land_change_run": run and run.id,
            "land_change_run_date": run and run.run_date.isoformat(),
            "monitor_status": job.status.value if job else None,
            "offset": job.offset if job else 0,
            "error": job.error if job else None,
            "reading_run": job.result_id if job else None,
            "runs_read": len(jobs),
            "next_step": next_step,
            "olmoearth_land_change_url": self._land_change_url(run and run.id),
        }
