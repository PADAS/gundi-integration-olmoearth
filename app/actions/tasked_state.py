"""A tasked monitor's persisted ledger and the identity that keeps configurations isolated."""

import json
from datetime import date, datetime
from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field, root_validator

from app.olmoearth.ledger import AlertRecord, Outbox, ThumbnailDelivery, alert_key

from .configurations import PullEventsConfig

STATE_ACTION = "lcc_monitor_v1"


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
    selected_types: list[str]
    # None only until load() fills it on jobs saved before the area could change.
    area_of_interest: Optional[dict] = None
    changes_since: Optional[date] = None
    viewer_config_id: Optional[str] = None
    viewer_publish_failures: int = 0
    include_thumbnails: bool = False
    result_id: Optional[str] = None
    status: JobStatus = JobStatus.PENDING
    offset: int = 0
    error: Optional[str] = None


class MonitorState(BaseModel):
    identity: dict
    # The schedule settings next_slot counts in; None on state saved before the
    # schedule could change.
    schedule: Optional[dict] = None
    next_slot: int = 0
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


IDENTITY_FIELDS = {"project_id", "model_id"}
# Changing these restarts the schedule instead of needing a new monitor.
SCHEDULE_FIELDS = {"schedule_start", "cadence"}


def _settings(config: PullEventsConfig, fields: set) -> dict:
    return json.loads(config.json(include=fields))


def monitor_identity(config: PullEventsConfig, base_url: str) -> dict:
    """The settings a monitor's jobs and event IDs depend on; changing any needs a new monitor."""
    return {"base_url": base_url, **_settings(config, IDENTITY_FIELDS)}


def monitor_schedule(config: PullEventsConfig) -> dict:
    return _settings(config, SCHEDULE_FIELDS)
