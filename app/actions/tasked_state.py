"""A tasked monitor's persisted ledger and the identity that keeps configurations isolated."""

import json
from datetime import date, datetime
from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field, root_validator

from app.olmoearth.ledger import AlertRecord, Outbox, ThumbnailDelivery, alert_key

from .configurations import PullEventsConfig

STATE_ACTION = "lcc_monitor_v1"
# Where Reset Monitor keeps how many times the monitor was reset, apart from the
# ledger it removes.
RESET_SOURCE = "reset"


class JobStatus(str, Enum):
    PENDING = "pending"
    COLLECTING = "collecting"
    COMPLETE = "complete"
    FAILED = "failed"
    NEEDS_EXPORT = "needs_export"


# Jobs that still have work to do; a new submission waits for these.
ACTIVE_JOB_STATUSES = frozenset({JobStatus.PENDING, JobStatus.COLLECTING})


class Job(BaseModel):
    """One submitted prediction and how far its result has been read.

    Only the settings that may change between jobs are kept; the rest are pinned
    by the monitor identity and read from the live configuration.
    """

    name: str
    submitted_at: datetime
    prediction_id: str
    reference_time: str
    # The model the prediction was submitted with. None only until load() fills it
    # on jobs saved before the model could change.
    model_id: Optional[str] = None
    selected_types: list[str]
    # None only until load() fills it on jobs saved before the area could change.
    area_of_interest: Optional[dict] = None
    changes_since: Optional[date] = None
    viewer_config_id: Optional[str] = None
    viewer_publish_failures: int = 0
    # When publishing to the viewer first failed; with the failure count it decides
    # when to give up on the viewer link.
    viewer_publish_failed_at: Optional[datetime] = None
    include_thumbnails: bool = False
    result_id: Optional[str] = None
    status: JobStatus = JobStatus.PENDING
    offset: int = 0
    # Events Gundi refused and the monitor set aside, as external_event_id and
    # reason; they were not delivered. Kept here so they stay known if the
    # activity-log entry naming them is lost.
    set_aside: list[dict] = Field(default_factory=list)
    # When a monthly job's land change run was first found gone or unreadable, with
    # no read of it working since. Kept on a job stopped for that reason, which is
    # how it is told from one stopped for another.
    unreadable_since: Optional[datetime] = None
    error: Optional[str] = None

    @root_validator
    def _date_failures_saved_without_a_time(cls, values):
        """Jobs saved before the failure time was recorded count from submission.

        Otherwise a job that had nearly used the old run-count budget would wait a
        whole new window. Submission is the earliest the first failure can have been.
        """
        if values.get("viewer_publish_failures") and values.get("viewer_publish_failed_at") is None:
            values["viewer_publish_failed_at"] = values.get("submitted_at")
        return values


class MonitorState(BaseModel):
    identity: dict
    # The schedule settings next_slot counts in; None on state saved before the
    # schedule could change.
    schedule: Optional[dict] = None
    # The model new predictions are submitted with; None on state saved before
    # the model could change, when it was part of the identity.
    model_id: Optional[str] = None
    # A model change not yet noted in the activity log, as its earlier and new
    # model; cleared once the entry is written.
    model_change: Optional[dict] = None
    next_slot: int = 0
    # How many times the monitor had been reset when this ledger began. It is part
    # of each prediction's name, so a monitor never picks up, by name, a prediction
    # it submitted before a reset.
    generation: int = 0
    jobs: list[Job] = Field(default_factory=list)
    # Alerted changes by alert_key (site and change type).
    alerts: dict[str, AlertRecord] = Field(default_factory=dict)
    outbox: Optional[Outbox] = None
    thumbnails: list[ThumbnailDelivery] = Field(default_factory=list)

    @root_validator(pre=True)
    def _alerts_from_site_records(cls, values):
        """State saved before alerts kept one record per site, listing its change
        types. Those changes stay alerted; their event IDs were never kept, so later
        runs leave those events as they are."""
        sites = values.pop("sites", None)
        if sites and not values.get("alerts"):
            values["alerts"] = {
                alert_key(site, change_type): {
                    "first_sent_at": record["first_seen_at"],
                    "last_run_id": record["last_prediction_id"],
                }
                for site, record in sites.items()
                for change_type in record.get("change_types", {})
            }
        return values


# The model is not among them: each job keeps the model it was submitted with,
# so a new model applies to later predictions and nothing else changes.
IDENTITY_FIELDS = {"project_id"}
# Changing these restarts the schedule instead of needing a new monitor.
SCHEDULE_FIELDS = {"schedule_start", "cadence"}


def _settings(config: PullEventsConfig, fields: set) -> dict:
    return json.loads(config.json(include=fields))


def monitor_identity(config: PullEventsConfig, base_url: str) -> dict:
    """The settings a monitor's jobs and event IDs depend on; changing any needs a new monitor."""
    return {"base_url": base_url, **_settings(config, IDENTITY_FIELDS)}


def monitor_schedule(config: PullEventsConfig) -> dict:
    return _settings(config, SCHEDULE_FIELDS)
