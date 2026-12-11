"""The shared event builder and alert routing work from a Detection alone."""

import ast
from dataclasses import replace
import datetime as dt
from pathlib import Path

import pytest

from app.olmoearth.change_events import (
    EventContext,
    build_event,
    event_id,
    event_update,
    plan_events,
)
from app.olmoearth.detection import Detection, InvalidDetectionError
from app.olmoearth.ledger import CREATE, UPDATE, AlertRecord, alert_key, route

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
    event = build_event(detection(), context(viewer_url="https://v.test/viewer/1"))

    details = event["event_details"]
    assert event["title"] == "OlmoEarth: mining"
    assert event["recorded_at"] == "2026-09-10T00:00:00+00:00"
    assert event["geometry"] == {"type": "Feature", "geometry": AREA, "properties": {}}
    assert details["site_id"].startswith("gh7:")
    assert details["external_event_id"] == event_id("integration-1", "result-run-1", "d1")
    assert details["first_discovered_at"] == details["last_seen_at"] == NOW.isoformat()
    # The model's properties pass through; oe_ provenance only fills form fields.
    assert details["ts_end"] == "2026-09-24"
    assert "oe_area_sq_km" not in details
    assert details["area_sq_km"] == 0.01
    assert details["oe_end_time"] == "2026-09-24T00:00:00+00:00"
    assert details["prediction_viewer_url"].startswith("https://v.test/viewer/1#13.95/")
    # The default form's OlmoEarth Link field shows the same link.
    assert details["olmoearth_link"] == details["prediction_viewer_url"]


def test_event_without_a_viewer_has_no_link():
    details = build_event(detection(), context())["event_details"]
    assert "olmoearth_link" not in details and "prediction_viewer_url" not in details


def test_update_refreshes_details_but_keeps_the_first_detection():
    first = dt.datetime(2026, 10, 1, tzinfo=dt.timezone.utc)
    alert = AlertRecord(
        first_sent_at=first, last_run_id="run-1", gundi_event_id="g", external_event_id="x1"
    )
    changes = event_update(build_event(detection(), context("run-2")), alert)
    assert set(changes) == {"event_details"}
    details = changes["event_details"]
    assert details["prediction_id"] == "run-2"
    assert details["last_seen_at"] == NOW.isoformat()
    # The whole details dict, so a destination that replaces details loses nothing.
    assert details["external_event_id"] == "x1"
    assert details["first_discovered_at"] == first.isoformat()
    assert details["change_outcome"] == "mining"
    # A run without a viewer clears the earlier run's link.
    assert details["prediction_viewer_url"] is None
    assert details["olmoearth_link"] == ""


def test_one_event_per_change_and_run():
    alerts = {}
    mining, road = alert_key("gh7:abc", "mining"), alert_key("gh7:abc", "new_road")
    assert route(alerts, mining, "run-1", NOW, "x1") == CREATE
    assert alerts[mining].external_event_id == "x1"
    # A second polygon of the same change in the same run sends nothing.
    assert route(alerts, mining, "run-1", NOW, "x2") is None
    # A later run cannot update an event whose Gundi ID never arrived.
    assert route(alerts, mining, "run-2", NOW, "x3") is None
    alerts[mining].gundi_event_id = "gundi-1"
    assert route(alerts, mining, "run-3", NOW, "x4") == UPDATE
    assert route(alerts, mining, "run-3", NOW, "x5") is None
    assert alerts[mining].external_event_id == "x1"
    # Another change type at the same site is its own event.
    assert route(alerts, road, "run-3", NOW, "x6") == CREATE


def test_invalid_geometry_is_rejected():
    line = {"type": "LineString", "coordinates": [[10, 10], [11, 11]]}
    with pytest.raises(InvalidDetectionError, match="not a valid regional polygon"):
        build_event(detection(geometry=line), context())


def imported_modules(path: Path):
    """Every module a file imports, with relative imports resolved."""
    package = "app.olmoearth"
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = package.rsplit(".", node.level - 1)[0] if node.level else ""
            module = ".".join(part for part in (base, node.module) if part)
            yield module
            # ``from .. import actions`` names the module among the imports.
            yield from (f"{module}.{alias.name}" for alias in node.names)


def test_import_guard_resolves_every_form(tmp_path):
    source = tmp_path / "x.py"
    source.write_text("import app.actions.a\nfrom ..actions import b\nfrom .. import actions\n")
    found = list(imported_modules(source))
    assert {"app.actions.a", "app.actions", "app.actions.b"} <= set(found)


def test_shared_code_does_not_import_monitor_code():
    for path in Path(__file__).parents[1].glob("*.py"):
        for module in imported_modules(path):
            assert not (
                module == "app.actions" or module.startswith("app.actions.")
            ), path.name


def land_change_context(run_id="run-1"):
    return replace(
        context(run_id, viewer_url="https://v.test/viewer/1"),
        land_change_url="https://oe.test/land-change?run=r1",
    )


def test_land_change_link_opens_the_change_in_its_months():
    details = build_event(detection(), land_change_context())["event_details"]
    link = details["olmoearth_link"]
    assert link.startswith(
        "https://oe.test/land-change?run=r1&when=2026-09..2026-09&at=10.000"
    )
    # The page frames the change; the Land Change link wins over a viewer link.
    assert "#15/10.000" in link and "viewer" not in link
    assert "confidence" not in link
    assert details["prediction_viewer_url"] == link


@pytest.mark.parametrize("score, confidence", [(100, "&confidence=39"), (128, None), (0, "&confidence=0")])
def test_land_change_link_shows_a_change_scored_below_the_default(score, confidence):
    found = detection(ts_end="2026-11-02", change_score_max_num=score)
    link = build_event(found, land_change_context())["event_details"]["olmoearth_link"]
    assert "&when=2026-09..2026-11" in link
    if confidence:
        assert confidence + "&at=" in link
    else:
        assert "confidence" not in link


def test_update_leaves_a_users_answer_alone():
    alert = AlertRecord(
        first_sent_at=NOW, last_run_id="run-1", gundi_event_id="g", external_event_id="x1"
    )
    details = event_update(build_event(detection(), context("run-2")), alert)["event_details"]
    assert not any(name.startswith("oe_feedback") for name in details)


def tile_detection(*sites, x=1.0):
    geometry = {
        "type": "Polygon",
        "coordinates": [[[x, 1.0], [x + 0.01, 1.0], [x + 0.01, 1.01], [x, 1.01], [x, 1.0]]],
    }
    return Detection(
        id=f"mining:{sites[0]}", geometry=geometry, change_type="mining",
        changed_on=dt.date(2026, 3, 1), properties={"ts_start": "2026-03-01"}, sites=sites,
    )


def test_a_change_that_gains_a_site_keeps_its_event():
    alerts = {}
    (first,), _ = plan_events([tile_detection("tile:16-5-5")], context(), alerts)
    assert first["event_details"]["site_id"] == "tile:16-5-5"
    alerts["tile:16-5-5:mining"].gundi_event_id = "gundi-1"
    # Next run it has grown west: a new first tile, and its outline (so the point
    # inside it) has moved.
    grown = tile_detection("tile:16-4-5", "tile:16-5-5", x=0.99)
    events, (update,) = plan_events([grown], context("run-2"), alerts)
    assert events == [] and update.event_id == "gundi-1"
    assert update.changes["event_details"]["site_id"] == "tile:16-5-5"
    assert list(alerts) == ["tile:16-5-5:mining"]


def test_a_change_alerted_by_its_position_keeps_its_event():
    # An event keyed before detections named their sites.
    alerts = {}
    plain = detection(geometry=tile_detection("tile:16-5-5").geometry)
    (first,), _ = plan_events([plain], context(), alerts)
    (key,) = alerts
    alerts[key].gundi_event_id = "gundi-1"
    events, updates = plan_events([tile_detection("tile:16-5-5")], context("run-2"), alerts)
    assert events == [] and len(updates) == 1 and list(alerts) == [key]


def test_a_geohash_cells_bounds_hold_its_points():
    from app.olmoearth.change_events import geohash, geohash_bounds

    lat, lon = -1.2345, 36.789
    cell = geohash(lat, lon, 7)
    west, south, east, north = geohash_bounds(cell)
    assert west <= lon < east and south <= lat < north
    # About 150 m across, and the cell of its own middle.
    assert 0.001 < east - west < 0.002 and 0.001 < north - south < 0.002
    assert geohash((south + north) / 2, (west + east) / 2, 7) == cell
    with pytest.raises(ValueError):
        geohash_bounds("not-one")
