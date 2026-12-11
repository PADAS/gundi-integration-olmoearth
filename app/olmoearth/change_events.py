"""Key detections to a site and build the Gundi event payloads EarthRanger receives.

Each event carries a ``site_id`` (the geohash cell containing the polygon). One
change type at one site is one event: a later run's detection of it becomes an
update to that event (``event_update``), not a new one.

The payload is the contract with EarthRanger: every kind of monitor builds its
events here, so they cannot drift apart.
"""

import hashlib
import json
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from typing import Iterable, Optional
from uuid import NAMESPACE_URL, uuid5

from .detection import (
    CHANGE_END_PROPERTY,
    Detection,
    InvalidDetectionError,
    parse_change_date,
)
from .geometry import polygon_shape
from .ledger import CREATE, UPDATE, AlertRecord, EventUpdate, alert_key, route

# site_id is "gh7:" plus the 7-character geohash (a cell about 150 m across) of a
# point inside the polygon. A site that drifts or grows across a cell edge gets a
# second ID and is reported as new. A stand-in until OlmoEarth assigns its own site
# or track IDs; the scheme prefix keeps the kinds of ID from colliding. A detection
# that names its own sites (Detection.sites) is keyed to one of those instead: see
# site_of.
SITE_PRECISION = 7

# How precise the LCC model's change dates are. A property of the model, not a
# partner setting; revisit when the model's date output is settled.
CHANGE_DATE_PRECISION = "month"

# event_details keys that the EarthRanger "OlmoEarth Detection" form displays, and
# the detection property each is filled from. The form's start and end times are the
# change window (ts_start/ts_end), not OlmoEarth's imagery window (oe_start_time).
# The EarthRanger form's "OlmoEarth Link" field, filled with the viewer link.
VIEWER_LINK_FIELD = "olmoearth_link"
FORM_START_TIME = "oe_start_time"
FORM_END_TIME = "oe_end_time"
FORM_FIELDS = {
    "class_id": "oe_class_id",
    "area_sq_km": "oe_area_sq_km",
    "oe_created_at": "oe_created_at",
    "oe_prediction_result_id": "oe_prediction_result_id",
    "oe_prediction_result_file_id": "oe_prediction_result_file_id",
}

# The form's feedback fields, which EarthRanger users fill in (feedback.py reads them).
# The connector never sends them, so an update leaves a user's answer in place.
FEEDBACK_CORRECT_FIELD = "oe_feedback_correct"
FEEDBACK_ISSUES_FIELD = "oe_feedback_issues"
FEEDBACK_COMMENT_FIELD = "oe_feedback_comment"

_GEOHASH_ALPHABET = "0123456789bcdefghjkmnpqrstuvwxyz"


@dataclass(frozen=True)
class EventContext:
    """Where a batch of detections came from, and how their events are labelled."""

    integration_id: str
    now: datetime
    event_type: str
    model_id: str
    # The run the detections came from: a prediction for a tasked monitor.
    run_id: str
    # The result the detections were read from; with the detection ID, it makes
    # each event's external ID.
    result_id: str
    reference_time: str
    # A viewer link without the map position, which each event appends; None when
    # the run has no viewer.
    viewer_url: Optional[str] = None
    # Studio's Land Change page showing the run's result, without the change's dates
    # and position, which each event adds (land_change_link). Used in place of
    # viewer_url when set.
    land_change_url: Optional[str] = None


def _utc_midnight(day: date) -> str:
    return datetime.combine(day, time(), timezone.utc).isoformat()


def form_fields(detection: Detection) -> dict:
    """The EarthRanger form's fields for one detection; absent properties are left out."""
    raw = detection.properties
    fields = {key: raw[name] for key, name in FORM_FIELDS.items() if name in raw}
    fields[FORM_START_TIME] = _utc_midnight(detection.changed_on)
    end = _change_end(detection)
    if end:
        fields[FORM_END_TIME] = _utc_midnight(end)
    return fields


def _change_end(detection: Detection) -> Optional[date]:
    raw = detection.properties
    return parse_change_date(raw[CHANGE_END_PROPERTY]) if CHANGE_END_PROPERTY in raw else None


def geohash_center(code: str) -> tuple[float, float]:
    """The longitude and latitude at the middle of a geohash cell."""
    west, south, east, north = geohash_bounds(code)
    return (west + east) / 2, (south + north) / 2


def geohash(lat: float, lon: float, precision: int) -> str:
    lat_range, lon_range = [-90.0, 90.0], [-180.0, 180.0]
    bits, cell, even, out = 0, 0, True, []
    while len(out) < precision:
        span = lon_range if even else lat_range
        value = lon if even else lat
        middle = (span[0] + span[1]) / 2
        cell <<= 1
        if value >= middle:
            cell |= 1
            span[0] = middle
        else:
            span[1] = middle
        even = not even
        bits += 1
        if bits == 5:
            out.append(_GEOHASH_ALPHABET[cell])
            bits, cell = 0, 0
    return "".join(out)


def geohash_bounds(cell: str) -> tuple[float, float, float, float]:
    """A geohash cell's west, south, east and north edges in degrees."""
    lat_range, lon_range = [-90.0, 90.0], [-180.0, 180.0]
    even = True
    for character in cell:
        index = _GEOHASH_ALPHABET.index(character)
        for bit in (16, 8, 4, 2, 1):
            span = lon_range if even else lat_range
            middle = (span[0] + span[1]) / 2
            if index & bit:
                span[0] = middle
            else:
                span[1] = middle
            even = not even
    return lon_range[0], lat_range[0], lon_range[1], lat_range[1]


# The Land Change page's default minimum confidence, in percent. A change below it is
# hidden there, and the page's ``at`` selects only a change it shows.
LAND_CHANGE_DEFAULT_CONFIDENCE = 50
# How the global map scores a change: change_score_max_num runs from 0 to 255.
CHANGE_SCORE_PROPERTY = "change_score_max_num"
CHANGE_SCORE_MAX = 255


def _month(day: date) -> str:
    return day.isoformat()[:7]


def land_change_link(page_url: str, detection: Detection, lon: float, lat: float) -> str:
    """The Land Change page, opened on this change.

    ``at`` opens the change's details, which is also where its feedback is given, but
    only for a change the page's filters show: ``when`` covers the change's months
    (the page shows only the latest month otherwise), and ``confidence`` is lowered
    for a change scored below the page's default.
    """
    first = detection.changed_on
    last = max(first, _change_end(detection) or first)
    params = [f"when={_month(first)}..{_month(last)}"]
    score = detection.properties.get(CHANGE_SCORE_PROPERTY)
    if isinstance(score, (int, float)) and not isinstance(score, bool):
        percent = int(100 * score / CHANGE_SCORE_MAX)
        if percent < LAND_CHANGE_DEFAULT_CONFIDENCE:
            params.append(f"confidence={max(percent, 0)}")
    params.append(f"at={lon:.6f},{lat:.6f}")
    separator = "&" if "?" in page_url else "?"
    return f"{page_url}{separator}{'&'.join(params)}#15/{lat:.6f}/{lon:.6f}"


def change_fingerprint(detection: Detection) -> str:
    """What the detection says about its change: its type, dates, polygon and the
    model's properties, without OlmoEarth's provenance (``oe_`` fields), which name
    the result it was read from and so differ every run."""
    content = {
        "change_type": detection.change_type,
        "changed_on": detection.changed_on.isoformat(),
        "geometry": detection.geometry,
        "properties": detection.model_properties(),
    }
    return hashlib.sha256(json.dumps(content, sort_keys=True, default=str).encode()).hexdigest()


def event_id(integration_id: str, result_id: str, detection_id: str) -> str:
    """The stable Gundi external ID for one detection in one result."""
    return str(uuid5(NAMESPACE_URL, f"{integration_id}:{result_id}:{detection_id}"))


def site_of(detection: Detection, position_site: str, alerts: dict[str, AlertRecord]) -> str:
    """The site a detection's change is keyed to.

    A detection that names its sites covers several (the global map's tiles), and
    its position moves when it gains one. So it is keyed to a site already alerted
    for its change type, which keeps a grown change on its first event, and else to
    its first. Its position is tried last, for events keyed before sites were named.
    A change whose keyed site drops out of it is reported as new.
    """
    if not detection.sites:
        return position_site
    for site in (*detection.sites, position_site):
        record = alerts.get(alert_key(site, detection.change_type))
        if record is None:
            continue
        if record.same_as is None:
            return site
        if alert_key(record.same_as, detection.change_type) in alerts:
            return record.same_as
    return detection.sites[0]


def build_event(
    detection: Detection, context: EventContext, alerts: Optional[dict[str, AlertRecord]] = None
) -> dict:
    """Build the Gundi event for one monitored detection. ``alerts`` are the changes
    already alerted, which decide the site of a detection that covers several.

    Performs no persistence or network operations.
    """
    try:
        geom = polygon_shape(detection.geometry)
    except ValueError as exc:
        raise InvalidDetectionError(
            f"Detection {detection.id} geometry is not a valid regional polygon."
        ) from exc
    point = geom.representative_point()
    site = site_of(
        detection, f"gh{SITE_PRECISION}:{geohash(point.y, point.x, SITE_PRECISION)}", alerts or {}
    )
    # The form's fields are text, so a list (the global map's pre_change lists all a
    # change lost) arrives as one.
    props = {
        name: ", ".join(map(str, value)) if isinstance(value, list) else value
        for name, value in detection.model_properties().items()
    }
    props.update(
        {
            "prediction_id": context.run_id,
            "prediction_result_id": context.result_id,
            "external_event_id": event_id(
                context.integration_id, context.result_id, detection.id
            ),
            "feature_id": detection.id,
            "model_id": context.model_id,
            "first_discovered_at": context.now.isoformat(),
            "last_seen_at": context.now.isoformat(),
            "estimated_change_date": detection.changed_on.isoformat(),
            # The model's, unless the detection knows better (the global map's older
            # changes are dated only to the year).
            "change_date_precision": detection.properties.get(
                "change_date_precision", CHANGE_DATE_PRECISION
            ),
            "prediction_reference_time": context.reference_time,
            "site_id": site,
            **form_fields(detection),
            # The form's change outcome; with site_id, also the event's alert key.
            "change_outcome": detection.change_type,
        }
    )
    link = None
    if context.land_change_url:
        link = land_change_link(context.land_change_url, detection, point.x, point.y)
    elif context.viewer_url:
        link = f"{context.viewer_url}#13.95/{point.y:.6f}/{point.x:.6f}"
    if link:
        # The default event type's form shows olmoearth_link; forms set up before it
        # map prediction_viewer_url.
        props[VIEWER_LINK_FIELD] = props["prediction_viewer_url"] = link
    return {
        "title": f"OlmoEarth: {detection.change_type.replace('_', ' ')}",
        "event_type": context.event_type,
        "source": f"olmoearth-monitor:{context.integration_id}",
        "recorded_at": _utc_midnight(detection.changed_on),
        # EarthRanger polygon events take a GeoJSON Feature (or FeatureCollection)
        # and reject a point location alongside it.
        "geometry": {"type": "Feature", "geometry": detection.geometry, "properties": {}},
        "event_details": props,
    }


def event_alert_key(event: dict) -> Optional[str]:
    """The alert key (site and change type) of an event build_event made, or None
    for an event without one."""
    details = event.get("event_details", {})
    site, change_type = details.get("site_id"), details.get("change_outcome")
    return alert_key(site, change_type) if site and change_type else None


def event_update(event: dict, alert: AlertRecord) -> dict:
    """The changes that refresh an earlier run's event with this newer detection.

    Gundi updates an event's details; the polygon, title and date stay as the
    first detection set them. The update carries the whole details dict, with the
    first detection's ID and discovery time, so it is right whether the destination
    merges details or replaces them.
    """
    details = dict(event["event_details"])
    details["first_discovered_at"] = alert.first_sent_at.isoformat()
    details["external_event_id"] = alert.external_event_id
    # Clear an earlier run's link rather than leave it pointing at its prediction.
    # The form's link field is a string, so it is cleared to its default, "".
    details.setdefault(VIEWER_LINK_FIELD, "")
    details.setdefault("prediction_viewer_url", None)
    # A user's answer (the FEEDBACK_* fields) is left as it is: EarthRanger keeps the
    # answers and hands them over monthly, and one cleared here would be lost. Only
    # a detection that differs updates the event (ledger.route), so an answer is
    # read beside the change it judged, or the same change grown.
    return {"event_details": details}


def plan_events(
    detections: Iterable[Detection], context: EventContext, alerts: dict[str, AlertRecord]
) -> tuple[list[dict], list[EventUpdate]]:
    """New events and updates for a batch of detections, one per change per run.

    Records the decisions in ``alerts``, the caller's working copy.
    """
    events, updates = [], []
    for detection in detections:
        event = build_event(detection, context, alerts)
        details = event["event_details"]
        key = alert_key(details["site_id"], detection.change_type)
        if key in alerts and alerts[key].same_as is not None:
            # It points to a record that is gone (site_of follows one that is not),
            # so it stands for nothing.
            del alerts[key]
        action = route(
            alerts,
            key,
            context.run_id,
            context.now,
            details["external_event_id"],
            change_fingerprint(detection),
        )
        if action == CREATE:
            events.append(event)
        elif action == UPDATE:
            alert = alerts[key]
            updates.append(
                EventUpdate(event_id=alert.gundi_event_id, changes=event_update(event, alert))
            )
    return events, updates
