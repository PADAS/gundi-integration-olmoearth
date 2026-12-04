"""The shared event builder works from a Detection alone, without a tasked job."""

import ast
import datetime as dt
from pathlib import Path

import pytest

from app.olmoearth.change_events import EventContext, build_event, event_id
from app.olmoearth.detection import Detection, InvalidDetectionError
from app.olmoearth.ledger import NEW_CHANGE_TYPE, NEW_SITE, SEEN_BEFORE

NOW = dt.datetime(2026, 12, 2, tzinfo=dt.timezone.utc)
AREA = {
    "type": "Polygon",
    "coordinates": [[[10, 10], [10.001, 10], [10.001, 10.001], [10, 10.001], [10, 10]]],
}


def detection(change_type="mining", geometry=AREA, **properties):
    return Detection(
        id="d1",
        geometry=geometry,
        change_type=change_type,
        changed_on=dt.date(2026, 9, 10),
        properties={
            "post_change": change_type,
            "ts_start": "2026-09-10",
            "ts_end": "2026-09-24",
            "oe_area_sq_km": 0.01,
            **properties,
        },
    )


def context(run_id="run-1", viewer_url=None):
    return EventContext(
        integration_id="integration-1",
        now=NOW,
        event_type="olmoearth_detection",
        model_id="model-1",
        run_id=run_id,
        result_id=f"result-{run_id}",
        reference_time="2026-11-01T00:00:00+00:00",
        viewer_url=viewer_url,
    )


def test_event_payload_from_a_detection():
    sites = {}
    event = build_event(detection(), context(viewer_url="https://v.test/viewer/1"), sites)

    details = event["event_details"]
    assert event["title"] == "OlmoEarth: mining (new site)"
    assert event["recorded_at"] == "2026-09-10T00:00:00+00:00"
    assert event["geometry"] == {"type": "Feature", "geometry": AREA, "properties": {}}
    assert details["detection_kind"] == NEW_SITE
    assert details["site_id"] in sites
    assert details["external_event_id"] == event_id("integration-1", "result-run-1", "d1")
    # The model's properties pass through; oe_ provenance only fills form fields.
    assert details["ts_end"] == "2026-09-24"
    assert "oe_area_sq_km" not in details
    assert details["area_sq_km"] == 0.01
    assert details["oe_end_time"] == "2026-09-24T00:00:00+00:00"
    assert details["prediction_viewer_url"].startswith("https://v.test/viewer/1#13.95/")


def test_repeats_are_counted_per_run():
    sites = {}
    kinds = [
        build_event(detection(), context("run-1"), sites)["event_details"]["detection_kind"],
        # A second detection at the same site in the same run is not a repeat.
        build_event(detection(), context("run-1"), sites)["event_details"]["detection_kind"],
        build_event(detection("new_road"), context("run-2"), sites)["event_details"]["detection_kind"],
        build_event(detection(), context("run-3"), sites)["event_details"]["detection_kind"],
    ]
    assert kinds == [NEW_SITE, NEW_SITE, NEW_CHANGE_TYPE, SEEN_BEFORE]


def test_invalid_geometry_is_rejected():
    line = {"type": "LineString", "coordinates": [[10, 10], [11, 11]]}
    with pytest.raises(InvalidDetectionError, match="not a valid regional polygon"):
        build_event(detection(geometry=line), context(), {})


def test_shared_code_does_not_import_monitor_code():
    for path in Path(__file__).parents[1].glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith("app.actions"), path.name
