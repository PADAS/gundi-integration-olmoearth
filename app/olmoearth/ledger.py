"""The persisted records every monitor keeps: alerted changes, the outbox, thumbnails.

Every run looks back years, so each run finds the same older changes again. A change
(one change type at one site) gets one EarthRanger event: the first run to find it
creates the event, and later runs update that event when their detection of it
differs. A detection that is the same as the one the event shows sends nothing, so a
user's answer on the event stays.
"""

from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field

CREATE = "create"
UPDATE = "update"


class AlertRecord(BaseModel):
    """The EarthRanger event for one change type at one site (a ``site_id`` cell)."""

    first_sent_at: datetime
    # The run that last created or updated the event; one event per change per run.
    last_run_id: str
    # Gundi's ID for the event, once Gundi acknowledged it. Without one the event
    # cannot be updated, so later runs leave it as it is.
    gundi_event_id: Optional[str] = None
    # The first event's ID for its detection; every update sends it back unchanged.
    external_event_id: Optional[str] = None
    # The detection the event shows (change_events.change_fingerprint). Unset on
    # records saved before it was kept; the next detection then updates the event.
    change_fingerprint: Optional[str] = None


class EventUpdate(BaseModel):
    """Changes for an event an earlier run created, sent once Gundi has its ID."""

    event_id: str
    changes: dict
    attempts: int = 0


class Outbox(BaseModel):
    """One page's delivery; the job's offset advances only once Gundi accepts it."""

    job_name: str
    # New events; each one's event_details name its alert key (event_alert_key).
    events: list[dict]
    updates: list[EventUpdate] = Field(default_factory=list)
    next_offset: int
    complete: bool


class FeedbackRecord(BaseModel):
    """Feedback on one EarthRanger event, as saved in OlmoEarth."""

    feedback_id: str
    # Feedback belongs to one prediction; an answer about a later one is new feedback.
    prediction_id: str
    # What was sent, so an unchanged answer is not sent again (Feedback.fingerprint).
    fingerprint: str


class ThumbnailDelivery(BaseModel):
    event_id: str
    event: dict
    side: str
    attempts: int = 0
    selection: Optional[dict] = None


def alert_key(site: str, change_type: str) -> str:
    return f"{site}:{change_type}"


def route(
    alerts: dict[str, AlertRecord],
    key: str,
    run_id: str,
    now: datetime,
    external_event_id: str,
    change_fingerprint: Optional[str] = None,
) -> Optional[str]:
    """CREATE for a change never alerted, UPDATE to refresh an earlier run's event
    with a detection that differs from the one it shows, or None to send nothing.
    Records the decision in ``alerts``; a created record keeps ``external_event_id``,
    the new event's ID."""
    record = alerts.get(key)
    if record is None:
        alerts[key] = AlertRecord(
            first_sent_at=now,
            last_run_id=run_id,
            external_event_id=external_event_id,
            change_fingerprint=change_fingerprint,
        )
        return CREATE
    # This run already created or updated the event (one run may split a site into
    # several polygons), or the event's ID is unknown. If Gundi rejects the event a
    # run created, the run's skipped polygons of the change are not sent instead;
    # a later page or prediction that finds the change again sends it.
    if record.last_run_id == run_id or record.gundi_event_id is None:
        return None
    record.last_run_id = run_id
    # The same change, found again (each monthly global map looks back over the same
    # years): the event already shows it, and an update would clear its answer.
    if change_fingerprint is not None and change_fingerprint == record.change_fingerprint:
        return None
    record.change_fingerprint = change_fingerprint
    return UPDATE
