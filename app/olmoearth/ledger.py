"""The persisted records every monitor keeps: sites seen, the outbox, thumbnails."""

from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field

NEW_SITE = "new_site"
NEW_CHANGE_TYPE = "new_change_type"
SEEN_BEFORE = "seen_before"


class SiteRecord(BaseModel):
    """What has been alerted at one site (a ``site_id`` cell) across runs.

    A run is one prediction for a tasked monitor. The field names are persisted, so
    they keep the prediction wording.
    """

    first_seen_at: datetime
    last_prediction_id: str
    # Each change type seen at the site, with the run that first reported it.
    change_types: dict[str, str] = Field(default_factory=dict)
    predictions: int = 1


class Outbox(BaseModel):
    """One page's delivery; the job's offset advances only once Gundi accepts it."""

    job_name: str
    events: list[dict]
    next_offset: int
    complete: bool


class ThumbnailDelivery(BaseModel):
    event_id: str
    event: dict
    side: str
    attempts: int = 0
    selection: Optional[dict] = None


def observe(
    sites: dict[str, SiteRecord], site: str, change_type: str, run_id: str, now: datetime
) -> tuple[str, SiteRecord]:
    """Record a detection at ``site``; return how it relates to earlier runs."""
    record = sites.get(site)
    if record is None:
        record = sites[site] = SiteRecord(first_seen_at=now, last_prediction_id=run_id)
    # Count runs, not detections: one run may split a site in several.
    elif record.last_prediction_id != run_id:
        record.last_prediction_id = run_id
        record.predictions += 1
    record.change_types.setdefault(change_type, run_id)
    if record.predictions == 1:
        return NEW_SITE, record
    if record.change_types[change_type] == run_id:
        return NEW_CHANGE_TYPE, record
    return SEEN_BEFORE, record
