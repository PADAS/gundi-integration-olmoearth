"""Contracts against Studio develop and recoverable LCC monitor workflows."""

import asyncio
import copy
import datetime as dt
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio
from pydantic import ValidationError
from shapely.geometry import shape

from app.actions import handlers
from app.actions.handlers import collect_was_idle
from app.actions import configurations as configurations_module
from app.actions.configurations import (
    ResetMonitorConfig,
    Cadence,
    PullEventsConfig,
    SubmitPredictionsConfig,
)
from app.actions import tasked_monitor as monitor_module
from app.actions.tasked_monitor import (
    Monitor,
    build_feature_query,
    schedule_slot,
)
from app.actions.tasked_state import STATE_ACTION, Job, JobStatus
from app.olmoearth import client
from app.olmoearth.change_events import geohash
from app.olmoearth.delivery import (
    GundiDeliveryError,
    GundiEventSender,
    GundiRejectedEvents,
    get_gundi_client,
)
from app.olmoearth.detection import parse_change_date
from app.olmoearth.ledger import alert_key
from gundi_client_v2.errors import GundiAPIError
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
)
from app.services.errors import classify_error
from app.services.retry_policies import is_retryable_failure
from app.services.state import IntegrationStateManager

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 10, 23, tzinfo=UTC)
PROJECT = "00000000-0000-0000-0000-000000000001"
MODEL = "00000000-0000-0000-0000-000000000002"
ORG = "00000000-0000-0000-0000-000000000003"
AREA = {
    "type": "Polygon",
    "coordinates": [[[10, 10], [11, 10], [11, 11], [10, 11], [10, 10]]],
}


@pytest.fixture
def config():
    return PullEventsConfig(
        project_id=PROJECT,
        model_id=MODEL,
        area_of_interest=AREA,
        schedule_start="2026-10-23",
        cadence="weekly",
        select_all_types=False,
        post_change_types=["mining"],
    )


@pytest.fixture(autouse=True)
def activity_log(mocker):
    """The template's activity log publishes to PubSub; record calls instead."""
    return mocker.patch.object(monitor_module, "log_action_activity", AsyncMock())


@pytest.fixture
def weekly_form(monkeypatch):
    """The form as it is with weekly monitors offered again."""
    monkeypatch.setattr(configurations_module, "WEEKLY_MONITORS_ENABLED", True)
    monkeypatch.setattr(PullEventsConfig, "__schema_cache__", {})
    yield
    PullEventsConfig.__schema_cache__.clear()


@pytest.fixture(autouse=True)
def small_pages(monkeypatch):
    monkeypatch.setattr(monitor_module, "FEATURE_PAGE_SIZE", 2)
    monkeypatch.setattr(monitor_module, "PAGES_PER_POLL", 1)


class MemoryState:
    """Stands in for IntegrationStateManager.get_state/set_state."""

    def __init__(self):
        self.value = {}
        # What is saved apart from the ledger, by source_id.
        self.other = {}

    async def get_state(self, *args, source_id="no-source"):
        if source_id != "no-source":
            return copy.deepcopy(self.other.get(source_id, {}))
        return copy.deepcopy(self.value)

    async def set_state(self, integration_id, action_id, state, source_id="no-source"):
        if source_id != "no-source":
            self.other[source_id] = copy.deepcopy(state)
        else:
            self.value = copy.deepcopy(state)

    async def delete_state(self, *args, source_id="no-source"):
        if source_id != "no-source":
            self.other.pop(source_id, None)
        else:
            self.value = {}


@pytest.fixture
def store():
    return MemoryState()


@pytest.fixture
def api():
    api = AsyncMock(spec=client.OlmoEarthClient)
    api.base_url = "https://example.test"
    api.verify_token.return_value = 0
    api.create_prediction.return_value = prediction("p1", status="pending")
    api.get_prediction.return_value = prediction("p1")
    api.get_model.return_value = client.Model(id=MODEL)
    api.search_predictions.return_value = client.PredictionSearchResponse(records=[])
    api.search_features.return_value = page([])
    return api


def prediction(pid="p1", status="completed", result_id="r1", formats=None):
    return client.Prediction(
        id=pid,
        status=status,
        result=client.PredictionResult(
            id=result_id,
            file_formats=formats if formats is not None else ["mvt", "png"],
        ),
    )


# A later end date: the change seen again by a later prediction, having grown. A
# detection the same as the event's sends no update.
GREW = "2026-10-08"


def feature(fid="f1", changed="2026-09-10", change_type="mining", geometry=None,
            end="2026-09-24"):
    return client.Feature.parse_obj(
        {
            "id": fid,
            "type": "Feature",
            "geometry": geometry or AREA,
            "properties": {
                "post_change": change_type,
                "ts_start": changed,
                "ts_end": end,
                "oe_start_time": "2026-10-01T00:00:00Z",
                "oe_prediction_result_id": "run-result-id",
                "oe_prediction_result_file_id": "file-id",
                "oe_created_at": "2026-10-22T06:10:05Z",
                "oe_class_id": 6,
                "oe_area_sq_km": 0.017,
            },
        }
    )


def page(features, total=None):
    return client.FeatureSearchResponse(
        records=features, meta=client.SearchMeta(total=total)
    )


def spread(*fids, **properties):
    """Features at distinct sites, so each is its own change and its own event."""
    return [
        feature(fid, geometry=moved(AREA, 0.01 * index), **properties)
        for index, fid in enumerate(fids)
    ]


def moved(geometry, dx):
    ring = [[x + dx, y] for x, y in geometry["coordinates"][0]]
    return {"type": "Polygon", "coordinates": [ring]}


def make_monitor(config, api, store, now=NOW):
    sender = SimpleNamespace(send=AsyncMock())
    return Monitor("integration-1", config, api, store, sender, now)


def pending_job(config, prediction_id="p1", name=None, reference_time="2026-10-01T00:00:00Z"):
    return Job(
        name=name or prediction_id,
        prediction_id=prediction_id,
        reference_time=reference_time,
        model_id=str(config.model_id),
        selected_types=config.selected_types,
        area_of_interest=config.area_of_interest,
        submitted_at=NOW,
    )


async def submit_and_complete(config, api, store, now=NOW):
    result = await make_monitor(config, api, store, now).submit()
    store.value["jobs"][-1]["status"] = "complete"
    return result


async def seed(config, api, store, jobs=None):
    monitor = make_monitor(config, api, store)
    await monitor.load()
    monitor.state.jobs = jobs or [
        pending_job(config, name="job")
    ]
    await monitor.save()
    return monitor


def test_monitor_form_requires_selection_and_valid_polygon(config):
    assert SubmitPredictionsConfig().run_on_schedule is False
    assert config.selected_types == ["mining"]
    assert "none" not in config.copy(update={"select_all_types": True}).selected_types
    for changes in (
        {"post_change_types": []},
        {"project_id": "bad"},
        {"area_of_interest": {"type": "Point", "coordinates": [1, 2]}},
        {"area_of_interest": "not json"},
    ):
        with pytest.raises(ValidationError):
            PullEventsConfig.parse_obj({**config.dict(), **changes})


def test_area_is_drawn_on_the_map_and_kept_as_text(config):
    """The portal's polygon widget draws or imports the area and stores GeoJSON text."""
    assert PullEventsConfig.schema()["properties"]["area_of_interest"]["type"] == "string"
    assert PullEventsConfig.ui_schema()["area_of_interest"]["ui:widget"] == "polygon"
    pasted = {**config.dict(), "area_of_interest": json.dumps(config.area_of_interest)}
    assert PullEventsConfig.parse_obj(pasted).area_of_interest == config.area_of_interest


def test_calendar_schedule_keeps_anchor_after_short_month(config):
    config.cadence = Cadence.MONTHLY
    config.schedule_start = dt.date(2024, 1, 31)
    assert schedule_slot(config, 1) == dt.date(2024, 2, 29)
    assert schedule_slot(config, 2) == dt.date(2024, 3, 31)
    config.schedule_start = dt.date(2024, 12, 31)
    assert schedule_slot(config, 2) == dt.date(2025, 2, 28)


def test_only_weekly_and_monthly_frequencies(config):
    assert [cadence.value for cadence in Cadence] == ["weekly", "monthly"]
    with pytest.raises(ValidationError):
        PullEventsConfig.parse_obj({**config.dict(), "cadence": "daily"})
    # Monitors saved with a removed frequency keep running monthly.
    for retired in ("quarterly", "annual"):
        saved = PullEventsConfig.parse_obj({**config.dict(), "cadence": retired})
        assert saved.cadence == Cadence.MONTHLY


def test_feature_filter_uses_post_change_and_not_a_moving_date_cursor(config):
    body = build_feature_query(config, pending_job(config), 6).as_body()
    assert body["intersects_geometry"] == AREA
    assert body["offset"] == 6
    assert body["property_filters"] == [
        {"property_name": "post_change", "keyword_filter": {"inc": ["mining"]}}
    ]
    assert "oe_created_at" not in body and "oe_start_time" not in body


@pytest.mark.parametrize(
    "value", [None, 145, "21", "2026-99-99", "2026-01-01T12:00:00"]
)
def test_encoded_or_invalid_dates_are_not_silently_used(value):
    with pytest.raises(IntegrationBadResponseError):
        parse_change_date(value)


@pytest.mark.asyncio
async def test_due_submission_is_saved_with_reference_date_and_no_vectorize_flag(
    config, api, store
):
    result = await make_monitor(config, api, store).submit()
    body = api.create_prediction.call_args.args[0]
    assert body["project_id"] == PROJECT
    assert body["start_time"] == body["end_time"] == "2026-10-09T00:00:00+00:00"
    assert body["geojson"]["features"][0]["geometry"] == AREA
    assert "vectorize" not in body
    assert result["submitted_prediction_id"] == "p1"
    assert store.value["jobs"][0]["prediction_id"] == "p1"
    assert store.value["next_slot"] == 1
    await make_monitor(config, api, store).submit()
    api.create_prediction.assert_awaited_once()


@pytest.mark.asyncio
async def test_reference_date_follows_the_configured_imagery_lag(config, api, store):
    config.imagery_lag_days = 125
    result = await make_monitor(config, api, store).submit()
    body = api.create_prediction.call_args.args[0]
    feature_times = body["geojson"]["features"][0]["properties"]
    assert body["start_time"] == body["end_time"] == "2026-06-20T00:00:00+00:00"
    assert feature_times["start_time"] == feature_times["end_time"] == body["start_time"]
    assert result["reference_date"] == body["start_time"]
    assert store.value["jobs"][0]["reference_time"] == body["start_time"]


@pytest.mark.parametrize("days", [-1, 731, "soon"])
def test_imagery_lag_outside_its_range_is_refused(config, days):
    with pytest.raises(ValidationError):
        PullEventsConfig(**{**config.dict(), "imagery_lag_days": days})


def lookahead_model(months):
    return client.Model(id=MODEL, wizard_answers={"lookahead_duration": months})


@pytest.mark.asyncio
async def test_a_model_that_looks_ahead_past_today_is_not_submitted(config, api, store):
    # Slot 2026-10-23, lag 14: reference 2026-10-09, window to 2027-02-09.
    api.get_model.return_value = lookahead_model(4)
    with pytest.raises(IntegrationConfigurationError) as raised:
        await make_monitor(config, api, store).submit()
    message = str(raised.value)
    assert "up to 2027-02-09" in message
    assert "at least 125" in message
    assert "Nothing was submitted" in message
    api.get_model.assert_awaited_once_with(MODEL, attempts=1)
    api.create_prediction.assert_not_called()
    assert store.value == {}


@pytest.mark.asyncio
async def test_the_window_has_to_end_before_today(config, api, store):
    api.get_model.return_value = lookahead_model(4)
    # 2026-06-23 plus four months is the day of the run: refused.
    config.imagery_lag_days = 122
    with pytest.raises(IntegrationConfigurationError):
        await make_monitor(config, api, store).submit()
    config.imagery_lag_days = 123
    result = await make_monitor(config, api, store).submit()
    assert result["reference_date"] == "2026-06-22T00:00:00+00:00"
    assert result["lookahead_check"] == "passed"
    assert store.value["next_slot"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("months", [1, 4, 11, 23])
async def test_the_lag_the_refusal_names_works_for_every_prediction_date(
    config, api, store, months
):
    api.get_model.return_value = lookahead_model(months)
    config.imagery_lag_days = 31 * months + 1
    for offset in range(800):
        day = dt.date(2026, 10, 23) + dt.timedelta(days=offset)
        monitor = make_monitor(config, api, store, dt.datetime.combine(day, dt.time(), UTC))
        assert await monitor._require_past_imagery(day, MODEL) == "passed"
        # A missed date sent later, as in catch-up, has a window further back still.
        missed = day - dt.timedelta(days=offset % 40)
        assert await monitor._require_past_imagery(missed, MODEL) == "passed"


@pytest.mark.asyncio
async def test_a_lookahead_no_allowed_lag_covers_says_so(config, api, store):
    api.get_model.return_value = lookahead_model(24)
    with pytest.raises(IntegrationConfigurationError) as raised:
        await make_monitor(config, api, store).submit()
    message = str(raised.value)
    assert "No imagery lag the setting allows (up to 730 days)" in message
    assert "at least" not in message


@pytest.mark.asyncio
async def test_a_whole_number_float_lookahead_is_read(config, api, store):
    api.get_model.return_value = lookahead_model(4.0)
    with pytest.raises(IntegrationConfigurationError):
        await make_monitor(config, api, store).submit()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answers, check",
    [
        (None, "not_stated"),
        ({}, "not_stated"),
        ({"lookahead_duration": None}, "not_stated"),
        ({"lookahead_duration": 0}, "not_stated"),
        ({"lookahead_duration": "4"}, "unreadable"),
        ({"lookahead_duration": 4.5}, "unreadable"),
        ({"lookahead_duration": True}, "unreadable"),
        ({"lookahead_duration": False}, "unreadable"),
        ({"lookahead_duration": -2}, "unreadable"),
        ({"lookahead_duration": 121}, "unreadable"),
        ({"lookahead_duration": 10**9}, "unreadable"),
    ],
)
async def test_a_model_without_a_usable_lookahead_is_submitted_and_the_result_says_why(
    config, api, store, answers, check
):
    api.get_model.return_value = client.Model(id=MODEL, wizard_answers=answers)
    result = await make_monitor(config, api, store).submit()
    assert result["submitted_prediction_id"] == "p1"
    assert result["lookahead_check"] == check


@pytest.mark.asyncio
async def test_a_model_that_cannot_be_read_does_not_stop_the_submission(config, api, store):
    api.get_model.side_effect = IntegrationConnectionError("timeout")
    result = await make_monitor(config, api, store).submit()
    assert result["submitted_prediction_id"] == "p1"
    assert result["lookahead_check"] == "skipped"


@pytest.mark.asyncio
async def test_a_recovered_prediction_is_not_checked_against_the_model(config, api, store):
    api.get_model.return_value = lookahead_model(4)
    api.search_predictions.return_value = client.PredictionSearchResponse(
        records=[prediction("recovered")]
    )
    result = await make_monitor(config, api, store).submit()
    assert result["recovered_prediction_id"] == "recovered"
    assert "lookahead_check" not in result
    api.get_model.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reported, kept",
    [
        ("2026-06-01T00:00:00+00:00", "2026-06-01T00:00:00+00:00"),
        ("2026-06-01T00:00:00Z", "2026-06-01T00:00:00+00:00"),
        ("2026-06-01T02:00:00+02:00", "2026-06-01T00:00:00+00:00"),
        ("1 June 2026", "1 June 2026"),
    ],
)
async def test_a_recovered_prediction_keeps_the_reference_date_it_was_sent_with(
    config, api, store, reported, kept
):
    sent = prediction("recovered")
    sent.start_time = reported
    api.search_predictions.return_value = client.PredictionSearchResponse(records=[sent])
    config.imagery_lag_days = 30
    result = await make_monitor(config, api, store).submit()
    assert result["reference_date"] == kept
    assert store.value["jobs"][0]["reference_time"] == kept


@pytest.mark.asyncio
async def test_get_model_reads_the_wizard_answers():
    def handler(request):
        assert request.url.path == f"/api/v1/models/{MODEL}"
        return httpx.Response(200, json={"records": [
            {"id": MODEL, "name": "m", "wizard_answers": {"lookahead_duration": 4},
             "checkpoint_token": "x"}
        ], "meta": None, "errors": None})

    async with client.OlmoEarthClient(
        "https://example.test", "token", transport=httpx.MockTransport(handler)
    ) as api:
        model = await api.get_model(MODEL)
    assert model.wizard_answers == {"lookahead_duration": 4}


def test_imagery_lag_defaults_to_two_weeks_and_follows_the_extra_date(config, weekly_form):
    assert config.imagery_lag_days == 14
    order = PullEventsConfig.ui_schema()["ui:order"]
    assert order.index("imagery_lag_days") == order.index("extra_prediction_on") + 1


@pytest.mark.asyncio
async def test_future_slot_does_not_submit(config, api, store):
    config.schedule_start = dt.date(2027, 1, 1)
    assert (await make_monitor(config, api, store).submit())["status"] == "not_due"
    api.create_prediction.assert_not_called()


@pytest.mark.asyncio
async def test_lost_submission_is_recovered_by_name_without_a_second_post(
    config, api, store
):
    api.create_prediction.side_effect = IntegrationConnectionError("timeout")
    with pytest.raises(IntegrationConnectionError):
        await make_monitor(config, api, store).submit()
    assert store.value == {}
    api.search_predictions.return_value = client.PredictionSearchResponse(
        records=[prediction("recovered")]
    )
    result = await make_monitor(config, api, store).submit()
    assert result["recovered_prediction_id"] == "recovered"
    assert api.search_predictions.call_args.args[0].name.eq == store.value["jobs"][0]["name"]
    assert store.value["next_slot"] == 1
    api.create_prediction.assert_awaited_once()


@pytest.mark.asyncio
async def test_submission_with_no_match_is_posted_again(config, api, store):
    api.create_prediction.side_effect = IntegrationConnectionError("timeout")
    with pytest.raises(IntegrationConnectionError):
        await make_monitor(config, api, store).submit()
    api.create_prediction.side_effect = None
    assert (await make_monitor(config, api, store).submit())["submitted_prediction_id"] == "p1"
    assert api.create_prediction.await_count == 2


@pytest.mark.asyncio
async def test_duplicate_predictions_block_submission(config, api, store):
    api.search_predictions.return_value = client.PredictionSearchResponse(
        records=[prediction("a"), prediction("b")], meta=client.SearchMeta(total=2)
    )
    with pytest.raises(IntegrationConfigurationError, match="Delete all but one"):
        await make_monitor(config, api, store).submit()
    api.create_prediction.assert_not_called()


@pytest.mark.asyncio
async def test_late_discovery_uses_change_date_and_keeps_both_result_ids(
    config, api, store
):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature()])
    result = await monitor.collect()
    event = monitor.sender.send.call_args.args[0][0]
    assert event["recorded_at"].startswith("2026-09-10")
    # EarthRanger polygon event types need a GeoJSON Feature and no point location.
    assert event["geometry"] == {"type": "Feature", "geometry": AREA, "properties": {}}
    assert "location" not in event
    assert event["event_details"]["first_discovered_at"].startswith("2026-10-23")
    assert event["event_details"]["prediction_result_id"] == "r1"
    assert event["event_details"]["oe_prediction_result_id"] == "run-result-id"
    assert result["job"]["status"] == "complete"
    assert api.search_features.call_args.args[0] == "r1"


@pytest.mark.asyncio
async def test_event_fills_the_earthranger_form_fields(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature(change_type="mining")])
    await monitor.collect()
    details = monitor.sender.send.call_args.args[0][0]["event_details"]
    assert {
        key: details[key]
        for key in [
            "change_outcome",
            "class_id",
            "area_sq_km",
            "oe_created_at",
            "oe_prediction_result_id",
            "oe_prediction_result_file_id",
            "oe_start_time",
            "oe_end_time",
        ]
    } == {
        "change_outcome": "mining",
        "class_id": 6,
        "area_sq_km": 0.017,
        "oe_created_at": "2026-10-22T06:10:05Z",
        "oe_prediction_result_id": "run-result-id",
        "oe_prediction_result_file_id": "file-id",
        # The change window, not OlmoEarth's imagery window (2026-10-01).
        "oe_start_time": "2026-09-10T00:00:00+00:00",
        "oe_end_time": "2026-09-24T00:00:00+00:00",
    }


@pytest.mark.asyncio
async def test_page_budget_resumes_without_marking_complete(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.side_effect = [
        page([feature("1"), feature("2")]),
        page([feature("3")]),
    ]
    await monitor.collect()
    assert store.value["jobs"][0]["offset"] == 2
    assert store.value["jobs"][0]["status"] == "collecting"
    await monitor.collect()
    assert api.search_features.call_args.args[1].offset == 2
    assert store.value["jobs"][0]["status"] == "complete"


@pytest.mark.asyncio
async def test_failed_delivery_resends_the_same_batch_next_run(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature()])
    monitor.sender.send.side_effect = RuntimeError("delivery acknowledgement lost")
    with pytest.raises(RuntimeError):
        await monitor.collect()
    first = copy.deepcopy(monitor.sender.send.call_args.args[0])
    assert store.value["jobs"][0]["offset"] == 0
    assert store.value["outbox"] is not None
    monitor.sender.send.side_effect = None
    result = await monitor.collect()
    assert monitor.sender.send.call_args.args[0] == first
    assert result["events_sent"] == 1
    api.search_features.assert_awaited_once()
    assert store.value["jobs"][0]["status"] == "complete"
    assert store.value["outbox"] is None


async def run_second_prediction(monitor, config, api, features):
    monitor.state.jobs.append(
        pending_job(config, "p2", name="second", reference_time="2026-10-08T00:00:00Z")
    )
    await monitor.save()
    api.get_prediction.return_value = prediction("p2", result_id="r2")
    api.search_features.return_value = page(features)
    return await monitor.collect()


ELSEWHERE = {
    "type": "Polygon",
    "coordinates": [[[20, 20], [20.01, 20], [20.01, 20.01], [20, 20.01], [20, 20]]],
}


@pytest.mark.asyncio
async def test_repeat_detection_updates_the_first_event(config, api, store):
    monitor = await seed(config, api, store)
    monitor.sender.update = AsyncMock()
    api.search_features.return_value = page([feature()])
    monitor.sender.send.return_value = [{"object_id": "gundi-event-1"}]
    first = await monitor.collect()
    assert first["events_sent"] == 1
    first_external_id = monitor.sender.send.call_args.args[0][0]["event_details"][
        "external_event_id"
    ]
    (alert,) = store.value["alerts"].values()
    assert alert["gundi_event_id"] == "gundi-event-1"
    assert alert["external_event_id"] == first_external_id

    monitor.sender.send.reset_mock()
    result = await run_second_prediction(
        monitor, config, api, [feature("different-feature-id", changed="2026-09-12")]
    )
    monitor.sender.send.assert_not_called()
    assert result["events_sent"] == 0
    assert result["events_updated"] == 1
    event_id, changes = monitor.sender.update.call_args.args
    assert event_id == "gundi-event-1"
    details = changes["event_details"]
    assert details["prediction_id"] == "p2"
    assert details["oe_start_time"].startswith("2026-09-12")
    assert details["external_event_id"] == first_external_id
    assert details["first_discovered_at"] == NOW.isoformat()
    (alert,) = store.value["alerts"].values()
    assert alert["last_run_id"] == "p2"
    assert store.value["outbox"] is None


@pytest.mark.asyncio
async def test_new_change_type_at_known_site_is_a_new_event(config, api, store):
    config = PullEventsConfig.parse_obj(
        {**config.dict(), "post_change_types": ["mining", "new_road"]}
    )
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature()])
    await monitor.collect()
    result = await run_second_prediction(
        monitor, config, api, [feature("road", change_type="new_road")]
    )
    assert result["events_sent"] == 1
    event = monitor.sender.send.call_args.args[0][0]
    assert event["title"] == "OlmoEarth: new road"
    assert sorted(key.split(":")[-1] for key in store.value["alerts"]) == [
        "mining",
        "new_road",
    ]


@pytest.mark.asyncio
async def test_one_change_split_into_polygons_is_one_event(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature("part-a"), feature("part-b")])
    result = await monitor.collect()
    assert result["events_sent"] == 1
    assert result["known_changes"] == 1


@pytest.mark.asyncio
async def test_distant_detection_is_a_different_change(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature(), feature("far", geometry=ELSEWHERE)])
    result = await monitor.collect()
    assert result["events_sent"] == 2
    assert result["known_changes"] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        httpx.ConnectError("down"),
        # The sender's empty API-key lookup, which the runner would retry.
        IntegrationBadResponseError("Gundi returned no API key for integration 1."),
    ],
)
async def test_failed_update_is_retried_then_dropped(
    config, api, store, activity_log, failure
):
    """Retried on later scheduled runs: the failure is reported as one the runner
    does not redeliver within seconds, which would spend every attempt at once."""
    monitor = await seed(config, api, store)
    monitor.sender.update = AsyncMock(side_effect=failure)
    api.search_features.return_value = page([feature()])
    monitor.sender.send.return_value = [{"object_id": "gundi-event-1"}]
    await monitor.collect()
    api.search_features.return_value = page([feature(end=GREW)])
    monitor.state.jobs.append(
        pending_job(config, "p2", name="second", reference_time="2026-10-08T00:00:00Z")
    )
    await monitor.save()
    api.get_prediction.return_value = prediction("p2", result_id="r2")
    for _ in range(monitor_module.UPDATE_ATTEMPTS - 1):
        with pytest.raises(GundiDeliveryError, match="next collection tries again") as raised:
            await monitor.collect()
        assert raised.value.__cause__ is failure
        assert is_retryable_failure(raised.value) is False
        assert store.value["outbox"]["updates"]
        assert store.value["jobs"][1]["offset"] == 0
    result = await monitor.collect()
    assert result["events_updated"] == 0
    assert store.value["outbox"] is None
    assert store.value["jobs"][1]["status"] == "complete"
    assert "keeps its earlier details" in activity_log.call_args.args[2]


async def updating_monitor(config, api, store, update):
    """A monitor whose first prediction created one event and whose second
    prediction is about to update it."""
    monitor = await seed(config, api, store)
    monitor.sender.update = update
    api.search_features.return_value = page([feature()])
    monitor.sender.send.return_value = [{"object_id": "gundi-event-1"}]
    await monitor.collect()
    api.search_features.return_value = page([feature(end=GREW)])
    monitor.state.jobs.append(
        pending_job(config, "p2", name="second", reference_time="2026-10-08T00:00:00Z")
    )
    await monitor.save()
    api.get_prediction.return_value = prediction("p2", result_id="r2")
    return monitor


@pytest.mark.asyncio
async def test_event_deleted_downstream_is_no_longer_updated_or_resent(
    config, api, store, activity_log
):
    update = AsyncMock(side_effect=GundiAPIError(404, '{"detail": "Not found."}'))
    monitor = await updating_monitor(config, api, store, update)
    result = await monitor.collect()
    assert result["events_updated"] == 0
    assert store.value["outbox"] is None
    (alert,) = store.value["alerts"].values()
    assert alert["gundi_event_id"] is None
    assert "no longer exists" in activity_log.call_args.args[2]
    # A third prediction neither patches the deleted event nor sends a new one.
    monitor.sender.send.reset_mock()
    monitor.state.jobs.append(
        pending_job(config, "p3", name="third", reference_time="2026-10-15T00:00:00Z")
    )
    await monitor.save()
    api.get_prediction.return_value = prediction("p3", result_id="r3")
    result = await monitor.collect()
    assert result["job"]["prediction_id"] == "p3" and result["job"]["status"] == "complete"
    update.assert_awaited_once()
    monitor.sender.send.assert_not_awaited()
    assert result["events_sent"] == 0


@pytest.mark.asyncio
async def test_failed_warning_about_a_dropped_update_does_not_fail_the_run(
    config, api, store, activity_log, caplog
):
    update = AsyncMock(side_effect=GundiAPIError(400, '{"title": ["invalid"]}'))
    monitor = await updating_monitor(config, api, store, update)
    activity_log.side_effect = RuntimeError("publish failed")
    with caplog.at_level("ERROR", logger=monitor_module.__name__):
        await monitor.collect()
    assert store.value["outbox"] is None
    assert store.value["jobs"][1]["status"] == "complete"
    assert "keeps its earlier details" in caplog.text


@pytest.mark.asyncio
async def test_new_events_are_not_resent_when_an_update_fails(config, api, store):
    config = PullEventsConfig.parse_obj(
        {**config.dict(), "post_change_types": ["mining", "new_road"]}
    )
    monitor = await seed(config, api, store)
    monitor.sender.update = AsyncMock(side_effect=[httpx.ConnectError("down"), {}])
    api.search_features.return_value = page([feature()])
    monitor.sender.send.return_value = [{"object_id": "gundi-event-1"}]
    await monitor.collect()
    monitor.sender.send.reset_mock()
    monitor.sender.send.return_value = [{"object_id": "gundi-event-2"}]
    with pytest.raises(GundiDeliveryError):
        await run_second_prediction(
            monitor, config, api, [feature(end=GREW), feature("road", change_type="new_road")]
        )
    monitor.sender.send.assert_awaited_once()
    result = await monitor.collect()
    monitor.sender.send.assert_awaited_once()
    assert result["events_updated"] == 1
    assert {a["gundi_event_id"] for a in store.value["alerts"].values()} == {
        "gundi-event-1",
        "gundi-event-2",
    }


@pytest.mark.asyncio
async def test_state_saved_with_site_records_keeps_those_changes_alerted(
    config, api, store
):
    await seed(config, api, store)
    point = shape(AREA).representative_point()
    site = f"gh7:{geohash(point.y, point.x, 7)}"
    store.value["sites"] = {
        site: {
            "first_seen_at": NOW,
            "last_prediction_id": "old-prediction",
            "change_types": {"mining": "old-prediction"},
            "predictions": 3,
        }
    }
    store.value.pop("alerts", None)
    monitor = make_monitor(config, api, store)
    api.search_features.return_value = page([feature()])
    result = await monitor.collect()
    # The change was alerted before, without a known event ID: nothing is resent.
    assert result["events_sent"] == 0
    assert list(store.value["alerts"]) == [f"{site}:mining"]
    assert "sites" not in store.value


def test_site_id_is_a_standard_geohash():
    assert geohash(57.64911, 10.40744, 11) == "u4pruydqqvj"


@pytest.mark.asyncio
async def test_failed_prediction_is_recorded_and_other_jobs_can_continue(
    config, api, store
):
    monitor = await seed(config, api, store)
    api.get_prediction.return_value = prediction(status="failed")
    result = await monitor.collect()
    assert result["job"]["status"] == "failed"
    api.search_features.assert_not_called()


@pytest.mark.asyncio
async def test_raster_only_result_is_not_treated_as_no_detections(config, api, store):
    monitor = await seed(config, api, store)
    api.get_prediction.return_value = prediction(formats=["png"])
    with pytest.raises(IntegrationConfigurationError, match="vector"):
        await monitor.collect()
    api.search_features.assert_not_called()


@pytest.mark.asyncio
async def test_invalid_event_does_not_advance_or_drop_a_page(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature(changed=145)])
    with pytest.raises(IntegrationBadResponseError):
        await monitor.collect()
    assert store.value["jobs"][0]["offset"] == 0
    assert store.value["jobs"][0]["status"] == "failed"
    assert "offset 0" in store.value["jobs"][0]["error"]
    monitor.sender.send.assert_not_called()


@pytest.mark.asyncio
async def test_search_window_is_explicitly_incomplete(config, api, store):
    monitor = await seed(config, api, store)
    monitor.state.jobs[0].offset = 10000
    await monitor.save()
    result = await monitor.collect()
    assert result["job"]["status"] == "needs_export"
    api.search_features.assert_not_called()


@pytest.mark.asyncio
async def test_auth_failure_prevents_optional_auth_feature_search(config, api, store):
    monitor = await seed(config, api, store)
    api.get_prediction.side_effect = IntegrationAuthError("expired")
    with pytest.raises(IntegrationAuthError):
        await monitor.collect()
    api.search_features.assert_not_called()


@pytest.mark.asyncio
async def test_actual_http_contracts_use_nested_result_and_per_result_search(config):
    seen = []

    def route(request):
        seen.append(request)
        if request.url.path.endswith("/features/search"):
            return httpx.Response(200, json={"records": [], "meta": {"total": 0}})
        return httpx.Response(
            200,
            json={
                "records": [
                    {
                        "id": "p1",
                        "status": "completed",
                        "result": {"id": "studio-result", "file_formats": ["mvt"]},
                    }
                ]
            },
        )

    async with client.OlmoEarthClient(
        "https://example.test", "token", transport=httpx.MockTransport(route)
    ) as http:
        pred = await http.get_prediction("p1")
        await http.search_features(
            pred.result.id, build_feature_query(config, pending_job(config), 0)
        )
    assert seen[0].method == "GET"
    assert (
        seen[1].url.path == "/api/v1/prediction-results/studio-result/features/search"
    )
    assert "prediction_results" not in json.loads(seen[1].content)
    assert seen[1].headers["Authorization"] == "Bearer token"


@pytest.mark.asyncio
async def test_http_creation_timeout_is_not_retried():
    requests = []

    def route(request):
        requests.append(request)
        raise httpx.ReadTimeout("response lost", request=request)

    async with client.OlmoEarthClient(
        "https://example.test", "token", transport=httpx.MockTransport(route)
    ) as http:
        with pytest.raises(IntegrationConnectionError):
            await http.create_prediction({"name": "unique-job"})
    assert len(requests) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        {"records": [], "errors": [{"message": "partial"}]},
        {"records": [{"id": "p1"}], "errors": [{"message": "partial"}]},
        {"records": "invalid"},
    ],
)
async def test_incomplete_api_responses_are_not_checkpointed(payload):
    async with client.OlmoEarthClient(
        "https://example.test",
        "token",
        transport=httpx.MockTransport(lambda r: httpx.Response(200, json=payload)),
    ) as http:
        with pytest.raises(IntegrationBadResponseError):
            await http.search_predictions(client.PredictionSearchRequest())


@pytest.mark.asyncio
async def test_lock_prevents_overlapping_actions(config, mocker):
    mocker.patch.object(
        handlers.state_manager, "set_if_absent", AsyncMock(return_value=False)
    )
    release = mocker.patch.object(handlers.state_manager, "delete_state", AsyncMock())
    api_factory = mocker.patch.object(handlers, "client_for")
    assert await handlers.run_monitor(
        SimpleNamespace(id="integration-1"), config, Monitor.submit
    ) == {"status": "already_running"}
    api_factory.assert_not_called()
    release.assert_not_awaited()


@pytest.mark.asyncio
async def test_lock_released_after_failure(config, mocker):
    mocker.patch.object(
        handlers.state_manager, "set_if_absent", AsyncMock(return_value=True)
    )
    release = mocker.patch.object(handlers.state_manager, "delete_state", AsyncMock())
    mocker.patch.object(
        handlers, "client_for", side_effect=RuntimeError("test failure")
    )
    with pytest.raises(RuntimeError):
        await handlers.run_monitor(
            SimpleNamespace(id="integration-1"), config, Monitor.submit
        )
    release.assert_awaited_once()


@pytest.mark.asyncio
async def test_result_creation_failure_can_recover_later(config, api, store):
    monitor = await seed(config, api, store)
    api.get_prediction.return_value = prediction(status="result_creation_failed")
    await monitor.collect()
    assert store.value["jobs"][0]["status"] == "pending"
    api.get_prediction.return_value = prediction()
    await monitor.collect()
    assert store.value["jobs"][0]["status"] == "complete"


@pytest.mark.asyncio
async def test_changed_selection_only_applies_to_future_jobs(config, api, store):
    await seed(config, api, store)
    config.post_change_types = ["new_road"]
    api.search_features.return_value = page([feature()])
    result = await make_monitor(config, api, store).collect()
    assert result["events_sent"] == 1
    assert api.search_features.call_args.args[1].property_filters[
        0
    ].keyword_filter.inc == ["mining"]


@pytest.mark.asyncio
async def test_event_and_monitor_id_are_separate(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature()])
    await monitor.collect()
    event = monitor.sender.send.call_args.args[0][0]
    assert event["source"] == "olmoearth-monitor:integration-1"
    assert event["event_details"]["external_event_id"] != event["source"]


def test_portal_schema_and_example_keep_environment_and_ids_configurable(weekly_form):
    example = json.loads(
        (
            Path(__file__).resolve().parents[3] / "examples" / "lcc-monitor-weekly.json"
        ).read_text()
    )
    parsed = PullEventsConfig.parse_obj(example)
    schema = PullEventsConfig.schema()
    assert "project_id" in schema["properties"] and "model_id" in schema["properties"]
    assert not parsed.reads_global_map
    assert schema["properties"]["post_change_types"]["type"] == "array"
    assert schema["properties"]["post_change_types"]["uniqueItems"] is True
    assert PullEventsConfig.ui_schema()["post_change_types"]["ui:widget"] == "select"
    order = PullEventsConfig.ui_schema()["ui:order"]
    assert order[:2] == ["project_id", "model_id"]
    assert set(order) - {"*"} <= set(schema["properties"])
    assert parsed.selected_types == ["mining"]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 401, 403, 404, 422, 429])
async def test_rejected_submission_preserves_slot_for_retry(config, api, store, status):
    api.create_prediction.side_effect = IntegrationAuthError(
        "Rejected", status_code=status
    )
    with pytest.raises(IntegrationAuthError):
        await make_monitor(config, api, store).submit()
    assert store.value == {}
    api.create_prediction.side_effect = None
    await make_monitor(config, api, store).submit()
    assert store.value["next_slot"] == 1
    assert store.value["jobs"][0]["prediction_id"] == "p1"


@pytest.mark.asyncio
async def test_environment_change_cannot_reuse_saved_jobs(config, api, store):
    await seed(config, api, store)
    api.base_url = "https://another-environment.test"
    with pytest.raises(IntegrationConfigurationError, match="Environment"):
        await make_monitor(config, api, store).collect()
    api.get_prediction.assert_not_awaited()


@pytest.mark.asyncio
async def test_unacknowledged_batch_stays_in_outbox(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature("f1"), feature("f2", geometry=ELSEWHERE)])
    monitor.sender.send.side_effect = IntegrationBadResponseError("not acknowledged")
    with pytest.raises(IntegrationBadResponseError):
        await monitor.collect()
    assert len(store.value["outbox"]["events"]) == 2
    assert store.value["jobs"][0]["offset"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 422, 503])
async def test_failed_submission_saves_nothing_and_posts_once(config, store, status):
    posts, reads = [], []

    def route(request):
        if request.url.path.endswith("/search"):
            return httpx.Response(200, json={"records": [], "meta": {"total": 0}})
        if request.method == "POST":
            posts.append(request)
        # The model read before the POST fails the same way, once, and is passed over.
        else:
            reads.append(request)
        return httpx.Response(status, json={"detail": "failure"})

    async with client.OlmoEarthClient(
        "https://example.test", "token", transport=httpx.MockTransport(route)
    ) as api:
        with pytest.raises(IntegrationError):
            await make_monitor(config, api, store).submit()
    assert len(posts) == 1
    assert len(reads) == 1
    assert store.value == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["needs_export", "failed"])
async def test_stopped_job_does_not_block_next_submission(config, api, store, status):
    monitor = await seed(config, api, store)
    monitor.state.jobs[0].status = status
    await monitor.save()
    result = await make_monitor(config, api, store).submit()
    assert result["submitted_prediction_id"] == "p1"


@pytest.mark.asyncio
async def test_undelivered_page_is_kept_with_its_alerts_for_resend(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature()])
    monitor.sender.send.side_effect = IntegrationConnectionError("portal down")
    with pytest.raises(IntegrationConnectionError):
        await monitor.collect()
    assert store.value["outbox"] is not None
    assert store.value["jobs"][0]["offset"] == 0
    assert len(store.value["alerts"]) == 1
    monitor.sender.send.side_effect = None
    result = await monitor.collect()
    assert result["events_sent"] == 1
    assert monitor.sender.send.call_args.args[0][0]["title"] == "OlmoEarth: mining"


@pytest.mark.asyncio
async def test_event_type_can_change(config, api, store):
    await seed(config, api, store)
    config.event_type = "olmoearth_mining"
    await make_monitor(config, api, store).collect()


@pytest.mark.asyncio
async def test_accepted_page_commits_its_events(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature()])
    result = await monitor.collect()
    assert len(store.value["alerts"]) == 1
    assert result["known_changes"] == 1
    assert store.value["outbox"] is None


@pytest_asyncio.fixture
async def redis_state_manager():
    """A state manager on a Redis the developer opted in with OLMOEARTH_TEST_REDIS_URL.

    Never the app's own REDIS_HOST: these tests flush the database they use.
    """
    import redis.asyncio as redis

    url = os.environ.get("OLMOEARTH_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set OLMOEARTH_TEST_REDIS_URL to a disposable Redis to run this test")
    manager = IntegrationStateManager()
    manager.db_client = redis.Redis.from_url(url)
    await manager.db_client.flushdb()
    yield manager
    await manager.db_client.flushdb()
    await manager.db_client.aclose()


@pytest.mark.asyncio
async def test_monitor_alert_tracking_on_redis(config, api, redis_state_manager):
    monitor = await seed(config, api, redis_state_manager)
    monitor.sender.update = AsyncMock()
    monitor.sender.send.return_value = [{"object_id": "gundi-event-1"}]
    api.search_features.return_value = page([feature()])
    assert (await monitor.collect())["events_sent"] == 1
    result = await run_second_prediction(
        monitor, config, api, [feature("again", changed="2026-09-12")]
    )
    assert result["events_updated"] == 1
    ledger = await redis_state_manager.get_state("integration-1", STATE_ACTION)
    (alert,) = ledger["alerts"].values()
    assert alert["gundi_event_id"] == "gundi-event-1"
    assert alert["last_run_id"] == "p2"
    assert ledger["outbox"] is None


@pytest.mark.asyncio
async def test_page_saved_before_alerts_records_its_event_ids(config, api, store):
    """An outbox saved by the previous version still gets its events' Gundi IDs."""
    monitor = await seed(config, api, store)
    monitor.sender.send.return_value = [{"object_id": "gundi-event-1"}]
    api.search_features.return_value = page([feature()])
    monitor.sender.send.side_effect = IntegrationConnectionError("portal down")
    with pytest.raises(IntegrationConnectionError):
        await monitor.collect()
    store.value["outbox"]["keys"] = []  # the old shape carried no keys
    monitor.sender.send.side_effect = None
    await monitor.collect()
    (alert,) = store.value["alerts"].values()
    assert alert["gundi_event_id"] == "gundi-event-1"


def as_saved_before_alerts(value):
    """Saved state as the previous version kept it: site records, no alerts."""
    for key, alert in value.pop("alerts").items():
        site, change_type = key.rsplit(":", 1)
        value.setdefault("sites", {})[site] = {
            "first_seen_at": alert["first_sent_at"],
            "last_prediction_id": alert["last_run_id"],
            "change_types": {change_type: alert["last_run_id"]},
        }


@pytest.mark.asyncio
async def test_older_outbox_event_does_not_claim_a_migrated_alert(config, api, store):
    """A migrated record may stand for an earlier event than the one in the page
    (a repeat, or another polygon), so it gets no Gundi ID and is never updated."""
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature()])
    monitor.sender.send.side_effect = IntegrationConnectionError("portal down")
    with pytest.raises(IntegrationConnectionError):
        await monitor.collect()
    as_saved_before_alerts(store.value)
    later = make_monitor(config, api, store)
    later.sender.send.return_value = [{"object_id": "gundi-event-2"}]
    result = await later.collect()
    assert result["events_sent"] == 1
    (alert,) = store.value["alerts"].values()
    assert alert["gundi_event_id"] is None


@pytest.mark.asyncio
async def test_rejected_older_outbox_event_keeps_a_migrated_alert(config, api, store):
    """The record may stand for an event delivered earlier; dropping it would
    send the change again as a new event."""
    monitor = await seed(config, api, store)
    api.search_features.return_value = page(spread("f1", "f2"))
    monitor.sender.send.side_effect = IntegrationConnectionError("portal down")
    with pytest.raises(IntegrationConnectionError):
        await monitor.collect()
    as_saved_before_alerts(store.value)
    later = make_monitor(config, api, store)
    later.sender.send.side_effect = [
        GundiRejectedEvents({0: "invalid"}),
        [{"object_id": "e2"}],
    ]
    result = await later.collect()
    assert result["events_rejected"] == 1
    assert len(store.value["alerts"]) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [{"id": "e1"}, [{"id": "e1"}], None])
async def test_event_sender_update_patches_once(mocker, response):
    client_ = SimpleNamespace(update_event=AsyncMock(return_value=response))
    mocker.patch("app.olmoearth.delivery.get_gundi_client", AsyncMock(return_value=client_))
    await GundiEventSender("integration-1").update("e1", {"event_details": {"a": 1}})
    client_.update_event.assert_awaited_once_with(
        event_id="e1", data={"event_details": {"a": 1}}
    )


@pytest.mark.asyncio
async def test_event_sender_update_rejects_reported_errors(mocker):
    client_ = SimpleNamespace(update_event=AsyncMock(return_value={"errors": ["no"]}))
    mocker.patch("app.olmoearth.delivery.get_gundi_client", AsyncMock(return_value=client_))
    with pytest.raises(GundiDeliveryError):
        await GundiEventSender("integration-1").update("e1", {})


@pytest.mark.asyncio
async def test_event_sender_posts_once_per_call_and_reuses_its_client(mocker):
    client_ = SimpleNamespace(
        post_events=AsyncMock(side_effect=httpx.ReadTimeout("lost acknowledgement"))
    )
    lookup = mocker.patch(
        "app.olmoearth.delivery.get_gundi_client", AsyncMock(return_value=client_)
    )
    sender = GundiEventSender("integration-1")
    for _ in range(2):
        with pytest.raises(httpx.ReadTimeout):
            await sender.send([{"title": "test"}])
    lookup.assert_awaited_once()
    assert client_.post_events.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "response", [{"object_id": "1"}, [], ["id"], [{"errors": ["rejected"]}]]
)
async def test_event_sender_rejects_unclean_acknowledgement(mocker, response):
    client_ = SimpleNamespace(post_events=AsyncMock(return_value=response))
    mocker.patch("app.olmoearth.delivery.get_gundi_client", AsyncMock(return_value=client_))
    with pytest.raises(GundiDeliveryError):
        await GundiEventSender("integration-1").send([{"title": "test"}])


def sender_answering(mocker, **post_events):
    client_ = SimpleNamespace(post_events=AsyncMock(**post_events))
    mocker.patch("app.olmoearth.delivery.get_gundi_client", AsyncMock(return_value=client_))
    return GundiEventSender("integration-1")


@pytest.mark.asyncio
async def test_event_sender_names_the_events_a_refused_batch_blames(mocker):
    """Gundi validates the batch as a whole: a 400 with one entry per event, empty
    for the valid ones. Nothing was stored, so there are no acknowledgements."""
    refusal = GundiAPIError(400, json.dumps([{}, {"location": ["requires 'lat' and 'lon'."]}]))
    sender = sender_answering(mocker, side_effect=refusal)
    with pytest.raises(GundiRejectedEvents) as raised:
        await sender.send([{"title": "good"}, {"title": "bad"}])
    assert list(raised.value.rejected) == [1]
    assert "lat" in raised.value.rejected[1]
    assert is_retryable_failure(raised.value) is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refusal",
    [
        GundiAPIError(400, "duplicate key value violates unique constraint"),
        GundiAPIError(400, json.dumps({"detail": "bad request"})),
        GundiAPIError(400, json.dumps([{"title": ["too long"]}])),  # one entry, two sent
        GundiAPIError(400, json.dumps([{}, {}])),  # blames nothing
        # Not a verdict on the event's own fields.
        GundiAPIError(400, json.dumps([{}, {"non_field_errors": ["integration inactive"]}])),
        GundiAPIError(400, json.dumps([{"title": ["x"]}, {"non_field_errors": ["y"]}])),
        GundiAPIError(422, json.dumps([{}, {"title": ["too long"]}])),
        GundiAPIError(503, json.dumps([{}, {"title": ["too long"]}])),
    ],
)
async def test_event_sender_leaves_other_refusals_as_they_are(mocker, refusal):
    sender = sender_answering(mocker, side_effect=refusal)
    with pytest.raises(GundiAPIError) as raised:
        await sender.send([{"title": "one"}, {"title": "two"}])
    assert raised.value is refusal


@pytest.mark.asyncio
async def test_errors_in_an_accepted_answer_are_resent_not_set_aside(mocker):
    """Only a refused batch names events for good; an "errors" entry in a 2xx
    answer may be temporary, so the batch is sent again as a whole."""
    sender = sender_answering(mocker, return_value=[{"object_id": "a"}, {"errors": ["no"]}])
    with pytest.raises(GundiDeliveryError) as raised:
        await sender.send([{"title": "a"}, {"title": "b"}])
    assert not isinstance(raised.value, GundiRejectedEvents)


@pytest.mark.asyncio
async def test_rejected_event_is_set_aside_and_the_rest_of_the_page_delivered(
    config, api, store, activity_log
):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page(spread("f1", "f2"))
    monitor.sender.send.side_effect = [
        GundiRejectedEvents({0: '{"location": ["invalid"]}'}),
        [{"object_id": "e2"}],
    ]
    result = await monitor.collect()
    first, second = (call.args[0] for call in monitor.sender.send.call_args_list)
    assert len(first) == 2 and second == first[1:]
    assert result["events_sent"] == 1
    assert result["events_rejected"] == 1
    assert result["job"]["events_rejected_total"] == 1
    assert store.value["outbox"] is None
    assert store.value["jobs"][0]["offset"] == 2
    (warning,) = [c for c in activity_log.call_args_list if "rejected" in c.args[2]]
    assert warning.kwargs["level"] == monitor_module.LogLevel.WARNING
    assert "lists 1 to 1 of 1" in warning.args[2]
    assert warning.kwargs["data"]["rejected"] == [
        {
            "external_event_id": first[0]["event_details"]["external_event_id"],
            "reason": '{"location": ["invalid"]}',
        }
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "resend",
    [
        httpx.ReadTimeout("lost acknowledgement"),
        GundiAPIError(400, "not a per-event answer"),
        GundiRejectedEvents({0: "invalid"}),
    ],
)
async def test_nothing_is_set_aside_unless_gundi_accepts_the_rest(
    config, api, store, activity_log, resend
):
    """Dropping an event needs the rest of its page accepted in the same run. A
    resend that fails, or is rejected again, leaves the page whole."""
    monitor = await seed(config, api, store)
    api.search_features.return_value = page(spread("f1", "f2"))
    monitor.sender.send.side_effect = [GundiRejectedEvents({1: "no lat"}), resend]
    if isinstance(resend, GundiRejectedEvents):
        # Reported with both reasons, as a failure the runner does not redeliver.
        with pytest.raises(GundiDeliveryError, match="stays in the outbox.*no lat; invalid") as raised:
            await monitor.collect()
        assert not isinstance(raised.value, GundiRejectedEvents)
        assert is_retryable_failure(raised.value) is False
        assert not [c for c in activity_log.call_args_list if "rejected" in c.args[2]]
    else:
        # The failure keeps its own type.
        with pytest.raises(type(resend)):
            await monitor.collect()
        warnings = [c for c in activity_log.call_args_list if "rejected" in c.args[2]]
        if is_retryable_failure(resend):
            # The runner redelivers within seconds; no warning per attempt.
            assert isinstance(resend, httpx.ReadTimeout) and not warnings
        else:
            # A warning carries the first answer's reason.
            (warning,) = warnings
            assert "stays in the outbox" in warning.args[2] and "no lat" in warning.args[2]
    activity_log.reset_mock()
    assert monitor.sender.send.await_count == 2
    assert len(store.value["outbox"]["events"]) == 2
    assert store.value["jobs"][0]["set_aside"] == []
    assert store.value["jobs"][0]["offset"] == 0
    # A later run starts from the whole page again and can then finish it.
    api.search_features.return_value = page([])
    monitor.sender.send.side_effect = [
        GundiRejectedEvents({1: "invalid"}),
        [{"object_id": "e1"}],
    ]
    result = await monitor.collect()
    assert len(monitor.sender.send.call_args_list[2].args[0]) == 2
    assert (result["events_sent"], result["events_rejected"]) == (1, 1)
    assert store.value["outbox"] is None
    # The job itself names what was dropped, whatever happens to the log entry.
    whole_page = monitor.sender.send.call_args_list[2].args[0]
    assert store.value["jobs"][0]["set_aside"] == [
        {
            "external_event_id": whole_page[1]["event_details"]["external_event_id"],
            "reason": "invalid",
        }
    ]


FAR_AREA = {
    "type": "Polygon",
    "coordinates": [[[30.0, 10.0], [30.01, 10.0], [30.01, 10.01], [30.0, 10.01], [30.0, 10.0]]],
}


@pytest.mark.asyncio
async def test_change_only_a_set_aside_event_reported_is_not_recorded_as_alerted(
    config, api, store, monkeypatch
):
    """Otherwise the change would count as alerted with no event behind it, and
    its next detection would send nothing."""
    monkeypatch.setattr(monitor_module, "FEATURE_PAGE_SIZE", 4)
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature("near"), feature("far", geometry=FAR_AREA)])
    monitor.sender.send.side_effect = [
        GundiRejectedEvents({1: "invalid"}),
        [{"object_id": "e1"}],
    ]
    await monitor.collect()
    near, far = (e["event_details"]["site_id"] for e in monitor.sender.send.call_args_list[0].args[0])
    assert near != far
    assert list(store.value["alerts"]) == [alert_key(near, "mining")]
    monitor.sender.send.side_effect = None
    monitor.sender.send.return_value = [{"object_id": "e2"}]
    result = await run_second_prediction(
        monitor, config, api, [feature("far-again", geometry=FAR_AREA)]
    )
    assert result["events_sent"] == 1


@pytest.mark.asyncio
async def test_set_aside_event_at_a_shared_site_leaves_the_kept_change_alerted(
    config, api, store, monkeypatch
):
    """Two change types at one site, one refused: only the refused one is undone."""
    monkeypatch.setattr(monitor_module, "FEATURE_PAGE_SIZE", 4)
    config = PullEventsConfig(
        **{**json.loads(config.json()), "post_change_types": ["mining", "new_road"]}
    )
    monitor = await seed(config, api, store)
    api.search_features.return_value = page(
        [feature("f1"), feature("f2", change_type="new_road")]
    )
    monitor.sender.send.side_effect = [
        GundiRejectedEvents({1: "invalid"}),
        [{"object_id": "e1"}],
    ]
    await monitor.collect()
    (key,) = store.value["alerts"]
    assert key.endswith(":mining")
    assert store.value["alerts"][key]["gundi_event_id"] == "e1"


@pytest.mark.asyncio
async def test_set_aside_new_event_leaves_a_known_change_and_its_update(config, api, store):
    monitor = await seed(config, api, store)
    monitor.sender.update = AsyncMock()
    monitor.sender.send.return_value = [{"object_id": "e1"}]
    api.search_features.return_value = page([feature()])
    await monitor.collect()
    (before,) = copy.deepcopy(list(store.value["alerts"].items()))
    monitor.sender.send.side_effect = [
        GundiRejectedEvents({0: "invalid"}),
        [{"object_id": "e3"}],
    ]
    far = moved(FAR_AREA, 0.01)
    result = await run_second_prediction(
        monitor,
        config,
        api,
        [
            feature("far", geometry=FAR_AREA),
            feature("again", end=GREW),
            feature("farther", geometry=far),
        ],
    )
    assert (result["events_sent"], result["events_rejected"]) == (1, 1)
    monitor.sender.update.assert_awaited_once()
    assert monitor.sender.update.await_args.args[0] == "e1"
    alerts = store.value["alerts"]
    assert len(alerts) == 2
    key, record = before
    assert alerts[key]["gundi_event_id"] == "e1"
    assert alerts[key]["first_sent_at"] == record["first_sent_at"]


@pytest.mark.asyncio
async def test_job_stops_setting_events_aside_at_its_limit(
    config, api, store, activity_log, monkeypatch
):
    """A fault spread thinly over many pages passes the half test on each one."""
    monkeypatch.setattr(monitor_module, "MAX_SET_ASIDE_PER_JOB", 2)
    monkeypatch.setattr(monitor_module, "FEATURE_PAGE_SIZE", 4)
    job = pending_job(config, name="job")
    job.set_aside = [{"external_event_id": "earlier", "reason": "invalid"}]
    monitor = await seed(config, api, store, jobs=[job])
    api.search_features.return_value = page(spread(*(f"f{n}" for n in range(4))))
    monitor.sender.send.side_effect = GundiRejectedEvents({0: "invalid", 3: "invalid"})
    with pytest.raises(GundiDeliveryError, match="already has 1 set aside.*stays in the outbox"):
        await monitor.collect()
    monitor.sender.send.assert_awaited_once()
    assert len(store.value["outbox"]["events"]) == 4
    assert len(store.value["jobs"][0]["set_aside"]) == 1
    # One rejection still fits under the limit.
    monitor.sender.send.side_effect = [
        GundiRejectedEvents({0: "invalid"}),
        [{"object_id": f"e{n}"} for n in range(3)],
    ]
    api.search_features.return_value = page([])
    result = await monitor.collect()
    assert result["events_rejected"] == 1
    assert result["job"]["events_rejected_total"] == 2


@pytest.mark.asyncio
async def test_key_lookup_failure_is_not_read_as_a_verdict_on_the_events(mocker):
    refusal = GundiAPIError(400, json.dumps([{}, {"title": ["too long"]}]))
    mocker.patch("app.olmoearth.delivery.get_gundi_client", AsyncMock(side_effect=refusal))
    with pytest.raises(GundiAPIError) as raised:
        await GundiEventSender("integration-1").send([{"title": "one"}, {"title": "two"}])
    assert raised.value is refusal


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "features, rejected",
    [
        (["f1"], {0: "bad type"}),  # a lone event shows nothing either way
        (["f1", "f2"], {0: "bad type", 1: "bad type"}),
        (["f1", "f2", "f3"], {0: "bad type", 2: "bad type"}),  # more than half
    ],
)
async def test_mostly_rejected_page_stays_in_the_outbox(
    config, api, store, activity_log, monkeypatch, features, rejected
):
    """That much refused looks like a wrong event type or a connector fault, not
    one bad event: nothing is set aside and the run fails without redelivery."""
    monkeypatch.setattr(monitor_module, "FEATURE_PAGE_SIZE", 4)
    monitor = await seed(config, api, store)
    api.search_features.return_value = page(spread(*features))
    monitor.sender.send.side_effect = GundiRejectedEvents(rejected)
    with pytest.raises(GundiDeliveryError, match="stays in the outbox.*bad type") as raised:
        await monitor.collect()
    assert not isinstance(raised.value, GundiRejectedEvents)
    assert is_retryable_failure(raised.value) is False
    monitor.sender.send.assert_awaited_once()
    assert len(store.value["outbox"]["events"]) == len(features)
    assert store.value["jobs"][0]["set_aside"] == []
    assert store.value["jobs"][0]["offset"] == 0
    assert not [c for c in activity_log.call_args_list if "rejected" in c.args[2]]


@pytest.mark.asyncio
async def test_rejection_on_the_page_that_finishes_the_job_is_still_reported(
    config, api, store, monkeypatch
):
    """The opening flush can complete the job; the result still describes it."""
    monkeypatch.setattr(monitor_module, "FEATURE_PAGE_SIZE", 4)
    monitor = await seed(config, api, store)
    api.search_features.return_value = page(spread("f1", "f2"))  # short, final
    monitor.sender.send.side_effect = httpx.ReadTimeout("lost acknowledgement")
    with pytest.raises(httpx.ReadTimeout):
        await monitor.collect()
    later = make_monitor(config, api, store)
    later.sender.send.side_effect = [GundiRejectedEvents({0: "invalid"}), [{"object_id": "e2"}]]
    result = await later.collect()
    assert result["events_rejected"] == 1
    assert result["job"]["status"] == "complete"
    assert result["job"]["events_rejected_total"] == 1


@pytest.mark.asyncio
async def test_every_set_aside_event_is_named_across_log_entries(
    config, api, store, activity_log, monkeypatch
):
    monkeypatch.setattr(monitor_module, "REJECTIONS_PER_LOG_ENTRY", 2)
    monkeypatch.setattr(monitor_module, "FEATURE_PAGE_SIZE", 8)
    monitor = await seed(config, api, store)
    api.search_features.return_value = page(spread(*(f"f{n}" for n in range(6))))
    monitor.sender.send.side_effect = [
        GundiRejectedEvents({0: "invalid", 2: "invalid", 5: "invalid"}),
        [{"object_id": f"e{n}"} for n in range(3)],
    ]
    await monitor.collect()
    sent = monitor.sender.send.call_args_list[0].args[0]
    entries = [c for c in activity_log.call_args_list if "rejected" in c.args[2]]
    assert ["lists 1 to 2 of 3" in e.args[2] for e in entries] == [True, False]
    assert "lists 3 to 3 of 3" in entries[1].args[2]
    named = [i["external_event_id"] for e in entries for i in e.kwargs["data"]["rejected"]]
    assert named == [sent[n]["event_details"]["external_event_id"] for n in (0, 2, 5)]


@pytest.mark.asyncio
async def test_failed_rejection_log_does_not_fail_the_run(
    config, api, store, activity_log, caplog
):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page(spread("f1", "f2"))
    monitor.sender.send.side_effect = [
        GundiRejectedEvents({0: "invalid"}),
        [{"object_id": "e2"}],
    ]
    activity_log.side_effect = RuntimeError("publish failed")
    with caplog.at_level("ERROR", logger=monitor_module.__name__):
        result = await monitor.collect()
    assert (result["events_sent"], result["events_rejected"]) == (1, 1)
    assert store.value["outbox"] is None
    refused = monitor.sender.send.call_args_list[0].args[0][0]
    assert refused["event_details"]["external_event_id"] in caplog.text


@pytest.mark.asyncio
async def test_failed_log_of_a_failed_resend_keeps_the_resend_failure(
    config, api, store, activity_log, caplog
):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page(spread("f1", "f2"))
    monitor.sender.send.side_effect = [
        GundiRejectedEvents({0: "no lat"}),
        GundiAPIError(400, "not a per-event answer"),
    ]
    activity_log.side_effect = RuntimeError("publish failed")
    with caplog.at_level("ERROR", logger=monitor_module.__name__):
        with pytest.raises(GundiAPIError):
            await monitor.collect()
    assert "no lat" in caplog.text
    assert len(store.value["outbox"]["events"]) == 2


@pytest.mark.asyncio
async def test_missing_gundi_api_key_stays_retryable(mocker):
    """An empty key lookup sent nothing, so it is not a delivery rejection and the
    runner may redeliver the run."""
    gundi = AsyncMock()
    gundi.__aenter__.return_value = gundi
    gundi.get_integration_api_key.return_value = None
    mocker.patch("app.olmoearth.delivery.GundiClient", return_value=gundi)
    with pytest.raises(IntegrationBadResponseError, match="no API key") as raised:
        await get_gundi_client("integration-1")
    assert not isinstance(raised.value, GundiDeliveryError)
    assert is_retryable_failure(raised.value) is True


def test_gundi_rejection_is_not_redelivered_and_does_not_blame_the_provider():
    """PubSub must not redeliver a run Gundi rejected: each redelivery would
    re-post the whole outbox page, accepted events included."""
    error = GundiDeliveryError("Gundi did not acknowledge every event.")
    assert is_retryable_failure(error) is False
    classified = classify_error(error)
    assert classified.error_type != "bad_response"
    assert "provider" not in classified.title
    # The contrast this guards: the same condition as a status-less bad response
    # is redelivered by the runner.
    assert is_retryable_failure(IntegrationBadResponseError("not acknowledged")) is True


@pytest.mark.asyncio
async def test_deleted_prediction_fails_its_job_instead_of_wedging(config, api, store):
    monitor = await seed(config, api, store)
    api.get_prediction.side_effect = IntegrationBadResponseError("gone", status_code=404)
    with pytest.raises(IntegrationBadResponseError, match="no longer exists"):
        await monitor.collect()
    assert store.value["jobs"][0]["status"] == "failed"
    api.get_prediction.reset_mock()
    await make_monitor(config, api, store).collect()
    api.get_prediction.assert_not_awaited()
    assert (await make_monitor(config, api, store).submit())["submitted_prediction_id"] == "p1"


@pytest.mark.asyncio
async def test_identity_change_names_the_changed_settings(config, api, store):
    await seed(config, api, store)
    config.project_id = ORG
    with pytest.raises(IntegrationConfigurationError, match=r"\(project_id\).*new monitor"):
        await make_monitor(config, api, store).collect()


def model_changes(activity_log):
    return [call for call in activity_log.await_args_list if "model changed" in call.args[2]]


@pytest.mark.asyncio
async def test_model_change_applies_to_later_predictions_and_keeps_the_monitor(
    config, api, store, activity_log
):
    """Switching the model does not need a new integration or reset anything."""
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature()])
    await monitor.collect()
    before = store.value
    assert before["jobs"][0]["status"] == "complete" and before["alerts"]

    config.model_id = ORG
    result = await make_monitor(config, api, store).submit()

    assert "submitted_prediction_id" in result and result["model_id"] == ORG
    assert api.create_prediction.await_args.args[0]["model_id"] == ORG
    after = store.value
    # The earlier job keeps the model it ran with; the new one records the new model.
    assert [job["model_id"] for job in after["jobs"]] == [MODEL, ORG]
    assert after["alerts"] == before["alerts"]
    assert after["schedule"] == before["schedule"]
    (change,) = model_changes(activity_log)
    assert MODEL in change.args[2] and ORG in change.args[2]
    assert change.kwargs["level"] == monitor_module.LogLevel.WARNING

    # Announced once, not on every run.
    await make_monitor(config, api, store).collect()
    assert len(model_changes(activity_log)) == 1


@pytest.mark.asyncio
async def test_prediction_in_flight_finishes_with_the_model_it_was_submitted_with(
    config, api, store
):
    await make_monitor(config, api, store).submit()
    config.model_id = ORG
    monitor = make_monitor(config, api, store)
    api.search_features.return_value = page([feature()])
    result = await monitor.collect()
    assert result["events_sent"] == 1
    assert result["job"]["model_id"] == MODEL
    event = monitor.sender.send.call_args.args[0][0]
    assert event["event_details"]["model_id"] == MODEL
    assert store.value["model_id"] == ORG
    api.create_prediction.assert_awaited_once()


@pytest.mark.asyncio
async def test_state_saved_when_the_model_was_pinned_switches_too(config, api, store, activity_log):
    """Older state kept the model in its identity and not on its jobs."""
    await seed(config, api, store)
    saved = store.value
    saved["identity"]["model_id"] = MODEL
    del saved["model_id"]
    for job in saved["jobs"]:
        del job["model_id"]
    store.value = saved

    config.model_id = ORG
    monitor = make_monitor(config, api, store)
    await monitor.load()

    assert [job.model_id for job in monitor.state.jobs] == [MODEL]
    assert store.value["model_id"] == ORG
    assert len(model_changes(activity_log)) == 1


@pytest.mark.asyncio
async def test_unchanged_model_is_not_announced(config, api, store, activity_log):
    await seed(config, api, store)
    await make_monitor(config, api, store).collect()
    assert model_changes(activity_log) == []
    assert store.value["jobs"][0]["model_id"] == MODEL


@pytest.mark.asyncio
async def test_model_change_not_logged_is_noted_on_the_next_run(config, api, store, activity_log):
    await seed(config, api, store)
    activity_log.side_effect = RuntimeError("log unavailable")
    config.model_id = ORG
    await make_monitor(config, api, store).load()
    # The switch itself is saved; only the note is still owed.
    assert store.value["model_id"] == ORG
    assert store.value["model_change"] == {"previous": MODEL, "model": ORG}

    activity_log.side_effect = None
    activity_log.reset_mock()
    await make_monitor(config, api, store).load()
    (change,) = model_changes(activity_log)
    assert MODEL in change.args[2] and ORG in change.args[2]
    assert store.value["model_change"] is None
    await make_monitor(config, api, store).load()
    assert len(model_changes(activity_log)) == 1


@pytest.mark.asyncio
async def test_model_changed_back_before_it_was_noted_is_not_announced(config, api, store, activity_log):
    await seed(config, api, store)
    activity_log.side_effect = RuntimeError("log unavailable")
    config.model_id = ORG
    await make_monitor(config, api, store).load()
    activity_log.side_effect = None
    activity_log.reset_mock()
    config.model_id = MODEL
    await make_monitor(config, api, store).load()
    assert model_changes(activity_log) == []
    assert store.value["model_change"] is None and store.value["model_id"] == MODEL


@pytest.mark.asyncio
async def test_model_change_that_cannot_be_saved_is_not_announced(config, api, store, activity_log):
    await seed(config, api, store)
    config.model_id = ORG
    monitor = make_monitor(config, api, store)
    monitor.store = SimpleNamespace(
        get_state=store.get_state, set_state=AsyncMock(side_effect=RuntimeError("state unavailable"))
    )
    with pytest.raises(RuntimeError, match="state unavailable"):
        await monitor.load()
    assert model_changes(activity_log) == []
    assert store.value["model_id"] == MODEL


@pytest.mark.asyncio
async def test_state_saved_when_the_model_was_pinned_and_unchanged_is_filled_quietly(
    config, api, store, activity_log
):
    await seed(config, api, store)
    saved = store.value
    saved["identity"]["model_id"] = MODEL
    del saved["model_id"]
    for job in saved["jobs"]:
        del job["model_id"]
    store.value = saved
    writes = store.set_state = AsyncMock(side_effect=store.set_state)

    monitor = make_monitor(config, api, store)
    await monitor.load()

    assert [job.model_id for job in monitor.state.jobs] == [MODEL]
    assert model_changes(activity_log) == []
    writes.assert_not_awaited()


@pytest.mark.asyncio
async def test_page_waiting_to_be_sent_keeps_the_model_it_was_built_with(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature()])
    monitor.sender.send.side_effect = RuntimeError("delivery acknowledgement lost")
    with pytest.raises(RuntimeError):
        await monitor.collect()
    assert store.value["outbox"] is not None

    config.model_id = ORG
    later = make_monitor(config, api, store)
    result = await later.collect()
    assert result["events_sent"] == 1
    assert later.sender.send.call_args.args[0][0]["event_details"]["model_id"] == MODEL


@pytest.mark.asyncio
@pytest.mark.parametrize("reported, recorded", [(MODEL, MODEL), (None, ORG)])
async def test_prediction_sent_before_a_model_change_is_found_by_name_not_sent_again(
    config, api, store, reported, recorded
):
    """The create answer was lost, then the model changed: the prediction is still
    adopted, and the job takes the model OlmoEarth reports for it when it does."""
    found = prediction("recovered")
    if reported:
        found = client.Prediction.parse_obj({**found.dict(), "model_id": reported})
    api.search_predictions.return_value = client.PredictionSearchResponse(records=[found])
    config.model_id = ORG
    result = await make_monitor(config, api, store).submit()
    assert result["recovered_prediction_id"] == "recovered"
    api.create_prediction.assert_not_called()
    search = api.search_predictions.call_args.args[0]
    assert search.model_id is None and search.project_id.eq == PROJECT
    assert store.value["jobs"][0]["model_id"] == recorded == result["model_id"]


OTHER_AREA = {
    "type": "Polygon",
    "coordinates": [[[20, 20], [21, 20], [21, 21], [20, 21], [20, 20]]],
}


@pytest.mark.asyncio
async def test_area_change_applies_to_the_next_job_only(config, api, store):
    await make_monitor(config, api, store).submit()
    config.area_of_interest = OTHER_AREA
    await make_monitor(config, api, store).collect()
    assert api.search_features.call_args.args[1].intersects_geometry.dict(
        exclude_none=True
    ) == AREA
    store.value["jobs"][0]["status"] = "complete"
    await make_monitor(config, api, store, now=NOW + dt.timedelta(weeks=1)).submit()
    body = api.create_prediction.call_args.args[0]
    assert body["geojson"]["features"][0]["geometry"] == OTHER_AREA
    assert store.value["jobs"][1]["area_of_interest"] == OTHER_AREA


@pytest.mark.asyncio
async def test_schedule_change_restarts_without_back_filling(config, api, store):
    await submit_and_complete(config, api, store)
    # Weekly from 1 August: 23 October is not a slot, so the next is 24 October.
    config.schedule_start = dt.date(2026, 8, 1)
    result = await make_monitor(config, api, store).submit()
    assert result == {"status": "not_due", "next_prediction_date": "2026-10-24"}
    api.create_prediction.assert_awaited_once()


@pytest.mark.asyncio
async def test_schedule_restarted_today_submits_today(config, api, store):
    await submit_and_complete(config, api, store)
    tomorrow = NOW + dt.timedelta(days=1)
    config.schedule_start = tomorrow.date()
    config.cadence = Cadence.MONTHLY
    await make_monitor(config, api, store, now=tomorrow).submit()
    body = api.create_prediction.call_args.args[0]
    assert body["start_time"] == "2026-10-10T00:00:00+00:00"
    assert store.value["next_slot"] == 1


@pytest.mark.asyncio
async def test_schedule_change_on_a_submission_day_does_not_resend(config, api, store):
    await submit_and_complete(config, api, store)
    config.cadence = Cadence.MONTHLY
    result = await make_monitor(config, api, store).submit()
    assert result == {"status": "not_due", "next_prediction_date": "2026-11-23"}
    api.create_prediction.assert_awaited_once()


@pytest.mark.asyncio
async def test_new_monitor_does_not_back_fill_a_past_start(config, api, store):
    config.schedule_start = dt.date(2026, 8, 1)
    result = await make_monitor(config, api, store).submit()
    assert result == {"status": "not_due", "next_prediction_date": "2026-10-24"}


@pytest.mark.asyncio
async def test_extra_prediction_runs_once_and_keeps_the_schedule(config, api, store):
    config.schedule_start = dt.date(2027, 1, 1)
    config.extra_prediction_on = NOW.date()
    result = await make_monitor(config, api, store).submit()
    assert result["submitted_prediction_id"] == "p1"
    assert store.value["jobs"][0]["name"] == "gundi:integration-1:extra-2026-10-23"
    assert store.value["next_slot"] == 0
    store.value["jobs"][0]["status"] = "complete"
    result = await make_monitor(config, api, store).submit()
    assert result == {"status": "not_due", "next_prediction_date": "2027-01-01"}
    api.create_prediction.assert_awaited_once()


@pytest.mark.asyncio
async def test_future_extra_prediction_waits(config, api, store):
    config.schedule_start = dt.date(2027, 1, 1)
    config.extra_prediction_on = dt.date(2026, 11, 1)
    assert (await make_monitor(config, api, store).submit())["status"] == "not_due"
    api.create_prediction.assert_not_called()


@pytest.mark.asyncio
async def test_each_extra_date_runs_once(config, api, store):
    config.schedule_start = dt.date(2027, 1, 1)
    for extra in ["2026-10-20", "2026-10-21", "2026-10-20"]:
        config.extra_prediction_on = dt.date.fromisoformat(extra)
        await submit_and_complete(config, api, store)
    assert api.create_prediction.await_count == 2


@pytest.mark.asyncio
async def test_state_from_before_editable_settings_keeps_its_schedule(config, api, store):
    store.value = {
        "identity": {
            "base_url": api.base_url,
            "project_id": PROJECT,
            "model_id": MODEL,
            "area_of_interest": AREA,
            "schedule_start": "2026-10-01",
            "cadence": "weekly",
        },
        "next_slot": 3,
        "jobs": [],
    }
    config.area_of_interest = OTHER_AREA
    config.schedule_start = dt.date(2026, 10, 1)
    await make_monitor(config, api, store).submit()
    assert api.create_prediction.call_args.args[0]["start_time"] == "2026-10-08T00:00:00+00:00"
    assert store.value["next_slot"] == 4
    assert "area_of_interest" not in store.value["identity"]


@pytest.mark.asyncio
async def test_stalled_prediction_fails_after_max_wait(config, api, store, activity_log):
    await seed(config, api, store)
    api.get_prediction.return_value = prediction(status="queued")
    soon = NOW + monitor_module.MAX_PREDICTION_WAIT - dt.timedelta(hours=1)
    assert (await make_monitor(config, api, store, now=soon).collect())["job"]["status"] == "pending"
    activity_log.assert_not_awaited()
    late = NOW + monitor_module.MAX_PREDICTION_WAIT + dt.timedelta(hours=1)
    result = await make_monitor(config, api, store, now=late).collect()
    assert result["job"]["status"] == "failed"
    assert "did not finish within 3 days (last status: queued)" in result["job"]["error"]
    assert activity_log.call_args.kwargs["level"] == monitor_module.LogLevel.WARNING
    assert "submitted_prediction_id" in await make_monitor(config, api, store, now=late).submit()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "setup,status",
    [
        (lambda api: setattr(api.get_prediction, "return_value", prediction(status="cancelled")), "failed"),
        (lambda api: setattr(api.search_features, "return_value", page([], total=20000)), "needs_export"),
    ],
)
async def test_quietly_stopped_job_logs_a_warning(config, api, store, activity_log, setup, status):
    monitor = await seed(config, api, store)
    setup(api)
    result = await monitor.collect()
    assert result["job"]["status"] == status
    (integration_id, action_id, title), kwargs = activity_log.call_args
    assert (integration_id, action_id) == ("integration-1", "pull_events")
    assert f"({status})" in title
    assert kwargs["level"] == monitor_module.LogLevel.WARNING


@pytest.mark.asyncio
async def test_result_reports_only_the_current_job(config, api, store):
    monitor = await seed(config, api, store)
    monitor.state.jobs.insert(0, pending_job(config, "old", name="old").copy(update={"status": "complete"}))
    await monitor.save()
    result = await make_monitor(config, api, store).collect()
    assert result["job"]["prediction_id"] == "p1"
    assert "jobs" not in result
    assert (await make_monitor(config, api, store).collect())["job"] is None


def test_form_dropdowns_name_registered_reference_actions(weekly_form):
    from app.actions.core import ReferenceActionConfiguration, discover_actions

    actions = discover_actions("app.actions.handlers", "action_")
    ui = PullEventsConfig.ui_schema()
    for field in ("project_id", "model_id"):
        reference = ui[field]["gundi:reference"]
        handler, config_model, _ = actions[reference["action"]]
        assert issubclass(config_model, ReferenceActionConfiguration)
        assert set(reference["params"]) <= set(config_model.__fields__)
        assert "ui:widget" not in ui[field]
    assert ui["model_id"]["gundi:reference"]["params"] == {"project_id": {"$data": "project_id"}}
    schema = PullEventsConfig.schema()["properties"]
    assert "UUID" in schema["project_id"]["description"]
    assert "UUID" in schema["model_id"]["description"]


@pytest.mark.asyncio
async def test_reference_actions_list_projects_and_finished_models(mocker):
    seen = []

    def route(request):
        seen.append((request.url.path, json.loads(request.content)))
        return httpx.Response(
            200,
            json={
                "records": [{"id": PROJECT, "name": "Mining pilot"}, {"id": MODEL}],
                "meta": {"total": 3},
                "errors": None,  # as OlmoEarth sends it on success
            },
        )

    mocker.patch.object(
        handlers,
        "client_for",
        lambda integration: client.OlmoEarthClient(
            "https://example.test", "token", transport=httpx.MockTransport(route)
        ),
    )
    from app.actions.configurations import ListModelsConfig, ListProjectsConfig

    projects = await handlers.action_list_projects(SimpleNamespace(), ListProjectsConfig())
    assert projects["options"][0] == {
        "value": PROJECT, "label": "Mining pilot", "description": None, "group": None
    }
    assert projects["options"][1]["label"] == MODEL
    assert projects["truncated"] is True
    await handlers.action_list_models(SimpleNamespace(), ListModelsConfig(project_id=PROJECT))
    path, body = seen[-1]
    assert path == "/api/v1/models/search"
    assert body["project_id"] == {"eq": PROJECT}
    assert body["model_type"] == {"eq": "fine_tuned"}
    assert body["status"] == {"eq": "completed"}


def test_null_envelope_fields_read_as_empty():
    parsed = client.NamedRecordResponse.parse_obj({"records": None, "meta": None, "errors": None})
    assert (parsed.records, parsed.meta.total, parsed.errors) == ([], None, [])


@pytest.mark.asyncio
async def test_legacy_pending_job_keeps_the_area_it_was_submitted_with(config, api, store):
    job = pending_job(config).dict()
    del job["area_of_interest"]
    store.value = {
        "identity": {
            "base_url": api.base_url,
            "project_id": PROJECT,
            "model_id": MODEL,
            "area_of_interest": AREA,
            "schedule_start": "2026-10-23",
            "cadence": "weekly",
        },
        "next_slot": 1,
        "jobs": [job],
    }
    config.area_of_interest = OTHER_AREA
    await make_monitor(config, api, store).collect()
    assert api.search_features.call_args.args[1].intersects_geometry.dict(
        exclude_none=True
    ) == AREA


VIEWER = "b1eeb680-1dc1-4e97-8636-6c4156bbbe9a"


@pytest.mark.asyncio
async def test_viewer_update_preserves_settings_and_is_idempotent():
    viewer = {
        "organization_id": ORG,
        "access_level": "public",
        "state": "published",
        "title": "Existing viewer",
        "thumbnail_image_id": "thumbnail",
        "project_settings_id": "settings",
        "description": "Description",
        "landing_page_order": 3,
        "ui_layout_config": {"legend": {"enabled": True}},
        "basemaps": [{"id": "basemap"}],
        "predictions": [{"id": "old-prediction"}],
        "prediction_results": [{"id": "old-result"}],
    }
    writes = []

    def respond(request):
        assert request.url.path == f"/api/v1/viewer_config/{VIEWER}"
        if request.method == "PUT":
            body = json.loads(request.content)
            writes.append(body)
            viewer["predictions"] = [{"id": pid} for pid in body["prediction_ids"]]
            viewer["prediction_results"] = [
                {"id": rid} for rid in body["prediction_result_ids"]
            ]
        return httpx.Response(200, json={"records": [viewer]})

    async with client.OlmoEarthClient(
        "https://example.test", "token", transport=httpx.MockTransport(respond)
    ) as api:
        await api.add_to_viewer(VIEWER, "p1", "r1")
        await api.add_to_viewer(VIEWER, "p1", "r1")
    assert len(writes) == 1
    assert writes[0] == {
        "organization_id": ORG,
        "access_level": "public",
        "state": "published",
        "title": "Existing viewer",
        "thumbnail_image_id": "thumbnail",
        "project_settings_id": "settings",
        "description": "Description",
        "landing_page_order": 3,
        "ui_layout_config": {"legend": {"enabled": True}},
        "basemap_ids": ["basemap"],
        "prediction_ids": ["old-prediction", "p1"],
        "prediction_result_ids": ["old-result", "r1"],
    }


@pytest.mark.asyncio
async def test_viewer_publication_precedes_delivery_and_retries(config, api, store):
    config.viewer_config_id = VIEWER
    lock = AsyncMock()
    lock.acquire.return_value = True
    store.db_client = SimpleNamespace(lock=lambda *args, **kwargs: lock)
    api.add_to_viewer.side_effect = IntegrationConnectionError("unavailable")
    api.search_features.return_value = page([feature()])
    monitor = await seed(config, api, store)
    store.value["jobs"][0]["viewer_config_id"] = VIEWER
    with pytest.raises(IntegrationConnectionError):
        await monitor.collect()
    monitor.sender.send.assert_not_awaited()
    api.search_features.assert_not_awaited()
    lock.release.assert_awaited_once()
    assert store.value["jobs"][0]["status"] == "pending"
    api.add_to_viewer.side_effect = None
    await monitor.collect()
    api.add_to_viewer.assert_awaited_with(VIEWER, "p1", "r1")
    event = monitor.sender.send.call_args.args[0][0]
    details = event["event_details"]
    assert details["prediction_id"] == "p1"
    assert details["prediction_viewer_url"] == (
        f"https://example.test/viewer/{VIEWER}"
        "?color_by=post_change&prediction_ids=p1#13.95/10.500000/10.500000"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        {"records": []},
        {"records": None},
        {"records": [{"access_level": "public"}]},
        {"errors": ["denied"], "records": []},
    ],
)
async def test_invalid_viewer_response_does_not_update(payload):
    requests = []

    def respond(request):
        requests.append(request.method)
        return httpx.Response(200, json=payload)

    async with client.OlmoEarthClient(
        "https://example.test", "token", transport=httpx.MockTransport(respond)
    ) as api:
        with pytest.raises(IntegrationBadResponseError):
            await api.add_to_viewer(VIEWER, "p1", "r1")
    assert requests == ["GET"]


@pytest.mark.asyncio
async def test_viewer_lock_contention_stops_collection(config, api, store):
    config.viewer_config_id = VIEWER
    lock = AsyncMock()
    lock.acquire.return_value = False
    store.db_client = SimpleNamespace(lock=lambda *args, **kwargs: lock)
    monitor = await seed(config, api, store)
    store.value["jobs"][0]["viewer_config_id"] = VIEWER
    with pytest.raises(IntegrationConnectionError, match="Another monitor"):
        await monitor.collect()
    api.add_to_viewer.assert_not_awaited()
    monitor.sender.send.assert_not_awaited()
    lock.release.assert_not_awaited()


@pytest.mark.asyncio
async def test_private_viewer_is_not_published():
    requests = []

    def respond(request):
        requests.append(request.method)
        return httpx.Response(200, json={"records": [{"access_level": "internal"}]})

    async with client.OlmoEarthClient(
        "https://example.test", "token", transport=httpx.MockTransport(respond)
    ) as api:
        with pytest.raises(IntegrationConfigurationError, match="already be public"):
            await api.add_to_viewer(VIEWER, "p1", "r1")
    assert requests == ["GET"]


@pytest.mark.asyncio
async def test_viewer_setting_is_saved_with_prediction(config, api, store):
    config.viewer_config_id = VIEWER
    monitor = make_monitor(config, api, store)
    await monitor.submit()
    assert store.value["jobs"][0]["viewer_config_id"] == VIEWER
    # Later configuration changes must not redirect the job's event links.
    config.viewer_config_id = None
    lock = AsyncMock()
    lock.acquire.return_value = True
    store.db_client = SimpleNamespace(lock=lambda *args, **kwargs: lock)
    api.search_features.return_value = page([feature()])
    await monitor.collect()
    api.add_to_viewer.assert_awaited_once_with(VIEWER, "p1", "r1")
    details = monitor.sender.send.call_args.args[0][0]["event_details"]
    assert f"/viewer/{VIEWER}?" in details["prediction_viewer_url"]


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [
    IntegrationConfigurationError("private viewer"),
    IntegrationAuthError("forbidden", status_code=403),
    IntegrationBadResponseError("missing viewer", status_code=404),
    # No status code: a malformed viewer response is permanent, not retried forever.
    IntegrationBadResponseError("Viewer configuration is missing required settings."),
])
async def test_permanent_viewer_error_delivers_events_without_link(
    config, api, store, activity_log, error
):
    lock = AsyncMock()
    lock.acquire.return_value = True
    store.db_client = SimpleNamespace(lock=lambda *args, **kwargs: lock)
    api.search_features.return_value = page([feature()])
    monitor = await seed(config, api, store)
    store.value["jobs"][0]["viewer_config_id"] = VIEWER
    api.add_to_viewer.side_effect = error
    await monitor.collect()
    api.add_to_viewer.assert_awaited_once()
    lock.release.assert_awaited_once()
    details = monitor.sender.send.call_args.args[0][0]["event_details"]
    assert details["prediction_id"] == "p1"
    assert "prediction_viewer_url" not in details
    job = store.value["jobs"][0]
    assert job["viewer_config_id"] is None
    assert job["status"] == "complete"
    assert any(
        "without a viewer link" in call.args[2] for call in activity_log.call_args_list
    )


@pytest.mark.asyncio
async def test_transient_viewer_errors_give_up_on_the_link(config, api, store):
    lock = AsyncMock()
    lock.acquire.return_value = True
    store.db_client = SimpleNamespace(lock=lambda *args, **kwargs: lock)
    api.search_features.return_value = page([feature()])
    monitor = await seed(config, api, store)
    store.value["jobs"][0]["viewer_config_id"] = VIEWER
    api.add_to_viewer.side_effect = IntegrationConnectionError("unavailable")
    # Redeliveries inside a short outage don't spend the budget, however many.
    for attempt in range(1, 26):
        monitor.now = NOW + dt.timedelta(minutes=attempt)
        with pytest.raises(IntegrationConnectionError):
            await monitor.collect()
        assert store.value["jobs"][0]["viewer_publish_failures"] == attempt
        monitor.sender.send.assert_not_awaited()
    first_failure = NOW + dt.timedelta(minutes=1)
    assert Job.parse_obj(store.value["jobs"][0]).viewer_publish_failed_at == first_failure
    # Still failing just inside the window: keep waiting.
    monitor.now = first_failure + monitor_module.VIEWER_PUBLISH_WAIT - dt.timedelta(minutes=1)
    with pytest.raises(IntegrationConnectionError):
        await monitor.collect()
    monitor.sender.send.assert_not_awaited()
    # Once the window has passed, the events go out without the link.
    monitor.now = first_failure + monitor_module.VIEWER_PUBLISH_WAIT
    await monitor.collect()
    details = monitor.sender.send.call_args.args[0][0]["event_details"]
    assert "prediction_viewer_url" not in details
    assert store.value["jobs"][0]["viewer_config_id"] is None


@pytest.mark.asyncio
async def test_elapsed_time_alone_does_not_give_up_on_the_link(config, api, store):
    """One failure, then a long gap in which publishing was never tried (runs
    failing earlier, a paused integration): the next failure must not drop the link."""
    lock = AsyncMock()
    lock.acquire.return_value = True
    store.db_client = SimpleNamespace(lock=lambda *args, **kwargs: lock)
    api.search_features.return_value = page([feature()])
    monitor = await seed(config, api, store)
    store.value["jobs"][0]["viewer_config_id"] = VIEWER
    api.add_to_viewer.side_effect = IntegrationConnectionError("unavailable")
    with pytest.raises(IntegrationConnectionError):
        await monitor.collect()
    monitor.now = NOW + monitor_module.VIEWER_PUBLISH_WAIT + dt.timedelta(hours=1)
    with pytest.raises(IntegrationConnectionError):
        await monitor.collect()
    job = store.value["jobs"][0]
    assert job["viewer_publish_failures"] == 2
    assert job["viewer_config_id"] == VIEWER
    monitor.sender.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_failures_saved_without_a_time_count_from_submission(config, api, store):
    """A job that had nearly used the old run-count budget when this deployed does
    not start a whole new window."""
    lock = AsyncMock()
    lock.acquire.return_value = True
    store.db_client = SimpleNamespace(lock=lambda *args, **kwargs: lock)
    api.search_features.return_value = page([feature()])
    monitor = await seed(config, api, store)
    saved = store.value["jobs"][0]
    saved.update(
        viewer_config_id=VIEWER,
        viewer_publish_failures=monitor_module.VIEWER_PUBLISH_ATTEMPTS - 1,
    )
    saved.pop("viewer_publish_failed_at", None)
    submitted_at = Job.parse_obj(saved).submitted_at
    assert Job.parse_obj(saved).viewer_publish_failed_at == submitted_at
    api.add_to_viewer.side_effect = IntegrationConnectionError("unavailable")
    monitor = make_monitor(
        config, api, store, now=submitted_at + monitor_module.VIEWER_PUBLISH_WAIT
    )
    await monitor.load()
    await monitor.collect()
    details = monitor.sender.send.call_args.args[0][0]["event_details"]
    assert "prediction_viewer_url" not in details
    assert store.value["jobs"][0]["viewer_config_id"] is None


@pytest.mark.asyncio
async def test_viewer_timeout_is_retryable_connectivity_error(config, api, store):
    lock = AsyncMock()
    lock.acquire.return_value = True
    store.db_client = SimpleNamespace(lock=lambda *args, **kwargs: lock)
    monitor = await seed(config, api, store)
    store.value["jobs"][0]["viewer_config_id"] = VIEWER
    api.add_to_viewer.side_effect = monitor_module.asyncio.TimeoutError()
    with pytest.raises(IntegrationConnectionError, match="Publishing.*timed out"):
        await monitor.collect()
    assert store.value["jobs"][0]["status"] == "pending"
    lock.release.assert_awaited_once()


@pytest.mark.asyncio
async def test_paging_does_not_republish_viewer(config, api, store):
    monitor = await seed(config, api, store)
    job = store.value["jobs"][0]
    job.update(viewer_config_id=VIEWER, result_id="r1", status="collecting")
    api.search_features.return_value = page([feature()])
    await monitor.collect()
    api.add_to_viewer.assert_not_awaited()
    assert monitor.sender.send.await_count == 1


@pytest.mark.asyncio
async def test_null_viewer_write_response_is_classified():
    viewer = {
        "organization_id": ORG, "access_level": "public", "state": "published",
        "ui_layout_config": {}, "basemaps": [], "predictions": [], "prediction_results": [],
    }
    methods = []

    def respond(request):
        methods.append(request.method)
        return httpx.Response(200, json={"records": [viewer] if request.method == "GET" else None})

    async with client.OlmoEarthClient(
        "https://example.test", "token", transport=httpx.MockTransport(respond)
    ) as api:
        with pytest.raises(IntegrationBadResponseError, match="not acknowledged"):
            await api.add_to_viewer(VIEWER, "p1", "r1")
    assert methods == ["GET", "PUT"]


@pytest.mark.asyncio
async def test_thumbnails_are_queued_with_event_acknowledgement(config, api, store):
    from app.olmoearth.ledger import Outbox
    config.include_thumbnails = True
    monitor = await seed(config, api, store)
    await monitor.load()
    job = monitor.state.jobs[0]
    job.include_thumbnails = True
    event = {"event_details": {
        "ts_start": "2026-08-01", "ts_end": "2026-09-01", "change_outcome": "mining", "site_id": "s",
    }}
    monitor.state.outbox = Outbox(job_name=job.name, events=[event], next_offset=1, complete=True)
    monitor.sender.send.return_value = [{"object_id": "created-event"}]
    await monitor.flush_outbox()
    assert store.value["outbox"] is None
    assert [(x["event_id"], x["side"]) for x in store.value["thumbnails"]] == [
        ("created-event", "before"), ("created-event", "after")]
    # The change type goes with each, for the attachment's name.
    assert [x["event"]["event_details"] for x in store.value["thumbnails"]] == [
        {"ts_start": "2026-08-01", "ts_end": "2026-09-01", "change_outcome": "mining"}
    ] * 2
    await monitor.flush_outbox()
    monitor.sender.send.assert_awaited_once()


@pytest.mark.asyncio
async def test_status_check_reports_what_olmoearth_says_and_changes_nothing(config, api, store, activity_log):
    await make_monitor(config, api, store).submit()
    api.get_prediction.return_value = prediction("p1", status="running")
    before = copy.deepcopy(store.value)
    writes = store.set_state = AsyncMock(side_effect=store.set_state)

    result = await make_monitor(config, api, store, NOW + dt.timedelta(hours=5)).status()

    assert result["prediction_id"] == "p1"
    assert result["prediction_name"] == before["jobs"][0]["name"]
    assert result["model_id"] == MODEL
    assert (result["olmoearth_status"], result["monitor_status"], result["in_flight"]) == ("running", "pending", True)
    assert result["hours_since_submission"] == 5.0
    assert "still working" in result["next_step"]
    assert result["olmoearth_project_url"] == f"https://example.test/projects/{PROJECT}"
    # Reads only: nothing saved, searched, sent or logged.
    writes.assert_not_awaited()
    assert store.value == before
    api.search_features.assert_not_called()
    activity_log.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "olmoearth, message, said",
    [("completed", None, "result is ready"), ("failed", "out of memory", "marks this prediction as stopped")],
)
async def test_status_check_says_what_happens_next(config, api, store, olmoearth, message, said):
    await make_monitor(config, api, store).submit()
    found = prediction("p1", status=olmoearth)
    found.error_message = message
    api.get_prediction.return_value = found
    result = await make_monitor(config, api, store).status()
    assert result["olmoearth_status"] == olmoearth and result["olmoearth_message"] == message
    assert said in result["next_step"]
    assert store.value["jobs"][0]["status"] == "pending"


@pytest.mark.asyncio
async def test_status_check_of_a_prediction_olmoearth_no_longer_has(config, api, store):
    await make_monitor(config, api, store).submit()
    api.get_prediction.side_effect = IntegrationBadResponseError("gone", status_code=404)
    result = await make_monitor(config, api, store).status()
    assert result["olmoearth_status"] == "not_found"
    assert store.value["jobs"][0]["status"] == "pending"


@pytest.mark.asyncio
async def test_status_check_with_nothing_in_flight_reports_the_latest_prediction(config, api, store):
    await submit_and_complete(config, api, store)
    result = await make_monitor(config, api, store).status()
    assert (result["in_flight"], result["monitor_status"]) == (False, "complete")
    assert "Nothing is in flight" in result["next_step"]


@pytest.mark.asyncio
async def test_status_check_before_any_prediction(config, api, store):
    result = await make_monitor(config, api, store).status()
    assert result["status"] == "no_prediction_submitted"
    api.get_prediction.assert_not_called()
    assert store.value == {}


@pytest.mark.asyncio
async def test_status_check_works_whatever_the_saved_settings_changed_to(config, api, store):
    """It reads the ledger as saved, so a changed project does not stop it."""
    await make_monitor(config, api, store).submit()
    config.project_id = ORG
    result = await make_monitor(config, api, store).status()
    assert result["prediction_id"] == "p1"
    # The link stays with the project the prediction was submitted to.
    assert result["olmoearth_project_url"] == f"https://example.test/projects/{PROJECT}"


@pytest.mark.asyncio
async def test_run_results_carry_olmoearth_status_and_the_project_link(config, api, store):
    submitted = await make_monitor(config, api, store).submit()
    assert submitted["olmoearth_project_url"] == f"https://example.test/projects/{PROJECT}"
    assert submitted["prediction_name"] == store.value["jobs"][0]["name"]

    api.get_prediction.return_value = prediction("p1", status="running")
    waiting = await make_monitor(config, api, store).collect()
    assert waiting["job"]["olmoearth_status"] == "running" and waiting["job"]["status"] == "pending"
    assert waiting["job"]["olmoearth_project_url"] == submitted["olmoearth_project_url"]

    api.get_prediction.return_value = prediction("p1")
    done = await make_monitor(config, api, store).collect()
    assert done["job"]["olmoearth_status"] == "completed"


@pytest.mark.asyncio
async def test_status_check_passes_on_an_olmoearth_failure_and_changes_nothing(config, api, store):
    await seed(config, api, store)
    saved = copy.deepcopy(store.value)
    api.get_prediction.side_effect = IntegrationBadResponseError("server error", status_code=500)
    with pytest.raises(IntegrationBadResponseError):
        await make_monitor(config, api, store).status()
    assert store.value == saved


def test_status_check_is_a_button_without_settings():
    from app.actions import handlers
    from app.actions.configurations import CheckPredictionStatusConfig
    from app.actions.core import ExecutableActionMixin, GenericActionConfiguration

    assert issubclass(CheckPredictionStatusConfig, GenericActionConfiguration)
    assert issubclass(CheckPredictionStatusConfig, ExecutableActionMixin)
    assert CheckPredictionStatusConfig.schema().get("required", []) == []
    assert handlers.action_check_prediction_status.action_title == "Check Prediction Status"


@pytest.mark.asyncio
async def test_collect_after_the_prediction_was_collected_is_quiet(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page([feature()])
    assert not collect_was_idle(await monitor.collect())
    api.get_prediction.reset_mock()
    later = make_monitor(config, api, store, NOW + dt.timedelta(hours=4))
    assert collect_was_idle(await later.collect())
    # Nothing is active, so OlmoEarth is not asked.
    api.get_prediction.assert_not_called()


@pytest.mark.asyncio
async def test_run_cut_off_during_updates_resumes_with_the_rest(config, api, store):
    monitor = await seed(config, api, store)
    api.search_features.return_value = page(spread("a", "b"))
    monitor.sender.send.return_value = [{"object_id": "g-a"}, {"object_id": "g-b"}]
    await monitor.collect()
    # Test pages hold two features, so an empty page ends the first prediction.
    api.search_features.return_value = page([])
    await monitor.collect()
    assert monitor.state.jobs[0].status == JobStatus.COMPLETE
    api.search_features.return_value = page(spread("a", "b", end=GREW))
    monitor.state.jobs.append(
        pending_job(config, "p2", name="second", reference_time="2026-10-08T00:00:00Z")
    )
    await monitor.save()
    api.get_prediction.return_value = prediction("p2", result_id="r2")
    # The runner's deadline cancels the run after the first update went through.
    monitor.sender.update = AsyncMock(side_effect=[None, asyncio.CancelledError()])
    with pytest.raises(asyncio.CancelledError):
        await monitor.collect()
    first = monitor.sender.update.call_args_list[0].args[0]
    later = make_monitor(config, api, store, NOW + dt.timedelta(hours=4))
    later.sender.update = AsyncMock()
    result = await later.collect()
    # Only the update the cut-off run did not finish is sent again.
    (call,) = later.sender.update.call_args_list
    assert call.args[0] != first and call.args[0] in {"g-a", "g-b"}
    assert result["events_updated"] == 1
    assert store.value["outbox"] is None


# -- Reset Monitor ---------------------------------------------------------
@pytest.mark.asyncio
async def test_reset_forgets_the_saved_state_and_says_what_it_was(config, api, store):
    await make_monitor(config, api, store).submit()
    result = await monitor_module.reset_monitor(store, "integration-1", NOW)
    assert result["status"] == "reset"
    assert result["forgotten"] == {
        "project_id": PROJECT,
        "predictions": 1,
        "predictions_in_flight": ["p1"],
        "changes_alerted": 0,
        "events_waiting": 0,
        "updates_waiting": 0,
        "thumbnails_waiting": 0,
    }
    assert store.value == {}
    assert store.other["reset"] == {"generation": 1, "reset_at": NOW.isoformat()}


@pytest.mark.asyncio
async def test_reset_with_nothing_saved_changes_nothing(store):
    assert await monitor_module.reset_monitor(store, "integration-1", NOW) == {
        "status": "nothing_to_reset"
    }
    assert store.other == {}


@pytest.mark.asyncio
async def test_reset_clears_state_it_cannot_read(store):
    store.value = {"jobs": "not a list"}
    result = await monitor_module.reset_monitor(store, "integration-1", NOW)
    assert result["forgotten"] == {"unreadable": True}
    assert store.value == {}


@pytest.mark.asyncio
async def test_reset_clears_state_that_is_not_json(store, mocker):
    store.value = {"anything": 1}
    real = store.get_state

    async def broken(*args, source_id="no-source"):
        if source_id == "no-source":
            raise json.JSONDecodeError("bad", "{", 0)
        return await real(*args, source_id=source_id)

    mocker.patch.object(store, "get_state", broken)
    result = await monitor_module.reset_monitor(store, "integration-1", NOW)
    assert result["status"] == "reset" and result["forgotten"] == {"unreadable": True}
    assert store.value == {}
    assert store.other["reset"]["generation"] == 1


@pytest.mark.asyncio
async def test_a_monitor_moved_to_another_project_runs_again_after_a_reset(config, api, store):
    await make_monitor(config, api, store).submit()
    config.project_id = ORG
    with pytest.raises(IntegrationConfigurationError, match="project_id"):
        await make_monitor(config, api, store).submit()
    await monitor_module.reset_monitor(store, "integration-1", NOW)
    api.create_prediction.return_value = prediction("p2", status="pending")
    result = await make_monitor(config, api, store).submit()
    assert result["submitted_prediction_id"] == "p2"
    assert api.create_prediction.call_args.args[0]["project_id"] == ORG
    assert store.value["identity"]["project_id"] == ORG
    assert [job["prediction_id"] for job in store.value["jobs"]] == ["p2"]


@pytest.mark.asyncio
async def test_a_reset_monitor_does_not_pick_up_the_predictions_of_before(config, api, store):
    """The same date in the same project: found by its old name, the completed
    prediction would be collected again and every event sent a second time."""
    first = await make_monitor(config, api, store).submit()
    assert first["prediction_name"] == "gundi:integration-1:2026-10-23"

    def search(request):
        found = request.name.eq == first["prediction_name"]
        return client.PredictionSearchResponse(records=[prediction("p1")] if found else [])

    api.search_predictions.side_effect = search
    await monitor_module.reset_monitor(store, "integration-1", NOW)
    api.create_prediction.return_value = prediction("p2", status="pending")
    again = await make_monitor(config, api, store).submit()
    assert again["prediction_name"] == "gundi:integration-1:r1:2026-10-23"
    assert again["submitted_prediction_id"] == "p2"
    assert store.value["generation"] == 1
    # The name stays the same for the rest of this ledger's life.
    await make_monitor(config, api, store).submit()
    assert [job["name"] for job in store.value["jobs"]] == [again["prediction_name"]]

    await monitor_module.reset_monitor(store, "integration-1", NOW)
    assert store.other["reset"]["generation"] == 2
    api.create_prediction.return_value = prediction("p3", status="pending")
    third = await make_monitor(config, api, store).submit()
    assert third["prediction_name"] == "gundi:integration-1:r2:2026-10-23"


@pytest.mark.asyncio
async def test_reset_and_lock_use_the_real_state_keys():
    manager = IntegrationStateManager()
    saved = {
        "integration_state.i1.lcc_monitor_v1.no-source": json.dumps({"identity": {"project_id": PROJECT}}),
    }
    db = AsyncMock()
    db.get.side_effect = lambda key: saved.get(key)
    db.set.side_effect = lambda key, value, **kw: saved.__setitem__(key, value)
    db.delete.side_effect = lambda key: saved.pop(key, None)
    manager.db_client = db
    result = await monitor_module.reset_monitor(manager, "i1", NOW)
    assert result["status"] == "reset"
    db.delete.assert_awaited_once_with("integration_state.i1.lcc_monitor_v1.no-source")
    assert list(saved) == ["integration_state.i1.lcc_monitor_v1.reset"]
    assert json.loads(saved["integration_state.i1.lcc_monitor_v1.reset"])["generation"] == 1


class LockingState(MemoryState):
    """MemoryState with the run lock the handlers take."""

    def __init__(self, locked=False):
        super().__init__()
        self.locked = locked
        self.taken = 0
        self.released = 0

    async def set_if_absent(self, *args, **kwargs):
        if self.locked:
            return False
        self.locked = True
        self.taken += 1
        return True

    async def delete_state(self, *args, source_id="no-source"):
        if source_id == "lock":
            self.locked = False
            self.released += 1
        else:
            await super().delete_state(*args, source_id=source_id)


TODAY = dt.date(2026, 12, 4)


@pytest.fixture
def reset_store(mocker):
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    # The handler's clock, so the tests do not depend on the day they run.
    clock = mocker.patch.object(handlers, "datetime")
    clock.now.return_value = dt.datetime(2026, 12, 4, 23, 59, tzinfo=UTC)
    saved = LockingState()
    saved.value = {"identity": {"project_id": PROJECT}}
    mocker.patch.object(handlers, "state_manager", saved)
    return saved


def integration_with(extra=None):
    data = {"extra_prediction_on": extra} if extra else {}
    saved = SimpleNamespace(action=SimpleNamespace(value="pull_events"), data=data)
    return SimpleNamespace(id="integration-1", configurations=[saved])


@pytest.mark.asyncio
@pytest.mark.parametrize("confirm_on", [None, "", "2026-12-03", "2026-12-05"])
async def test_reset_needs_todays_date_and_changes_nothing_without_it(reset_store, confirm_on):
    with pytest.raises(IntegrationConfigurationError, match="2026-12-04 in UTC"):
        await handlers.action_reset_monitor(
            integration_with(), ResetMonitorConfig(confirm_on=confirm_on)
        )
    assert reset_store.value == {"identity": {"project_id": PROJECT}}
    assert reset_store.taken == 0 and reset_store.released == 0


@pytest.mark.asyncio
async def test_confirmed_reset_clears_the_state_and_releases_the_lock(reset_store):
    result = await handlers.action_reset_monitor(
        integration_with(), ResetMonitorConfig(confirm_on=TODAY)
    )
    assert result["status"] == "reset"
    assert result["forgotten"]["project_id"] == PROJECT
    assert "warning" not in result
    assert reset_store.value == {}
    assert not reset_store.locked and reset_store.taken == 1 and reset_store.released == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("extra, warned", [("2026-12-04", True), ("2026-11-01", True), ("2026-12-05", False)])
async def test_reset_warns_about_an_extra_date_that_will_run_again(reset_store, extra, warned):
    result = await handlers.action_reset_monitor(
        integration_with(extra), ResetMonitorConfig(confirm_on=TODAY)
    )
    assert ("warning" in result) is warned
    if warned:
        assert extra in result["warning"]


@pytest.mark.asyncio
async def test_reset_releases_the_lock_when_it_fails(reset_store, mocker):
    mocker.patch.object(handlers, "reset_monitor", AsyncMock(side_effect=RuntimeError("redis")))
    with pytest.raises(RuntimeError):
        await handlers.action_reset_monitor(
            integration_with(), ResetMonitorConfig(confirm_on=TODAY)
        )
    assert not reset_store.locked and reset_store.released == 1


@pytest.mark.asyncio
async def test_reset_waits_for_a_running_action(reset_store):
    reset_store.locked = True
    result = await handlers.action_reset_monitor(
        integration_with(), ResetMonitorConfig(confirm_on=TODAY)
    )
    assert result == {"status": "already_running"}
    assert reset_store.value == {"identity": {"project_id": PROJECT}}
    # The lock belongs to the running action; it is not released here.
    assert reset_store.locked and reset_store.released == 0


def test_reset_is_a_button_with_one_optional_confirmation():
    schema = ResetMonitorConfig.schema()
    assert schema.get("required", []) == []
    assert list(schema["properties"]) == ["confirm_on"]
    assert handlers.action_reset_monitor.action_title == "Reset Monitor"
