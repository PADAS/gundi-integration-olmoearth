"""A detected change, independent of the result format it was read from.

Both kinds of monitor build detections from features-search polygons: a tasked
monitor from its own prediction's result, a monthly one from the global land
change map's. Either way, the event code reads only a ``Detection``.
"""

from dataclasses import dataclass
from typing import Tuple
from datetime import date, datetime, timezone

from app.services.errors import IntegrationBadResponseError

# The property holding the change date: the LCC model writes the start and end of
# the change window as ts_start and ts_end. Both reach event_details.
CHANGE_DATE_PROPERTY = "ts_start"
CHANGE_END_PROPERTY = "ts_end"


class InvalidDetectionError(IntegrationBadResponseError):
    """A detection in a result is unusable; retrying the same read cannot fix it."""


@dataclass(frozen=True)
class Detection:
    """One monitored change polygon.

    ``properties`` holds everything the source attached (the model's properties and
    OlmoEarth's ``oe_`` provenance fields) under their OlmoEarth names; events copy
    the model's properties into event_details and fill the EarthRanger form from
    the rest.
    """

    # Stable within its result; part of the event's external ID.
    id: str
    # A GeoJSON (Multi)Polygon in WGS84.
    geometry: dict
    # The post_change label.
    change_type: str
    # The estimated change date (the start of the change window).
    changed_on: date
    properties: dict
    # Site IDs that stay the same from run to run, for a source that has them (the
    # global map's tiles), most preferred first. A change is keyed to one of them
    # (change_events.site_of); without any, to its position.
    sites: Tuple[str, ...] = ()

    def model_properties(self) -> dict:
        return model_properties(self.properties)


def model_properties(properties: dict) -> dict:
    """The model's own properties, without OlmoEarth's ``oe_`` provenance fields."""
    return {name: value for name, value in properties.items() if not name.startswith("oe_")}


def parse_change_date(value) -> date:
    if not isinstance(value, str):
        raise InvalidDetectionError(
            "LCC change date must be an ISO date string; encoded months and timestep indices are unsupported."
        )
    try:
        if len(value) == 10:
            return date.fromisoformat(value)
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if stamp.tzinfo is None:
            raise ValueError("Missing timezone")
        return stamp.astimezone(timezone.utc).date()
    except ValueError as exc:
        raise InvalidDetectionError(
            "LCC change date is missing or is not an ISO date/time."
        ) from exc
