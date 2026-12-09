"""Monthly monitors read the global land change map instead of submitting predictions."""

import datetime as dt
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pydantic import SecretStr

from app import settings
from app.actions import handlers
from app.actions import tasked_monitor as monitor_module
from app.actions.configurations import AuthenticateConfig, PullEventsConfig
from app.actions.global_monitor import GLOBAL_MODEL, GlobalMonitor
from app.actions.handlers import api_token, collect_was_idle, monitor_for, submit_was_idle
from app.actions.tasked_monitor import Monitor
from app.olmoearth import client
from app.services.errors import IntegrationBadResponseError, IntegrationConfigurationError

from .test_olmoearth import AREA, MemoryState, page

NOW = dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc)
RESULT = "11111111-1111-1111-1111-111111111111"
NEXT_RESULT = "22222222-2222-2222-2222-222222222222"


@pytest.fixture
def config():
    return PullEventsConfig(
        area_of_interest=AREA, select_all_types=False, post_change_types=["mining"]
    )


@pytest.fixture
def store():
    return MemoryState()


@pytest.fixture(autouse=True)
def current_result(monkeypatch):
    monkeypatch.setattr(settings, "OLMOEARTH_GLOBAL_RESULT_ID", RESULT)
    monkeypatch.setattr(monitor_module, "FEATURE_PAGE_SIZE", 2)
    monkeypatch.setattr(monitor_module, "PAGES_PER_POLL", 1)
    monkeypatch.setattr(monitor_module, "log_action_activity", AsyncMock())


def global_result(result_id=RESULT, formats=("mvt", "png")):
    return client.GlobalResult(
        id=result_id,
        prediction_id=f"prediction-of-{result_id[:4]}",
        file_formats=list(formats),
        result_metadata={
            "start_datetime": "2024-11-01T00:00:00Z",
            "end_datetime": "2026-11-22T00:00:00Z",
        },
    )


@pytest.fixture
def api():
    api = AsyncMock(spec=client.OlmoEarthClient)
    api.base_url = "https://example.test"
    api.get_prediction_result.side_effect = lambda result_id: global_result(result_id)
    api.search_features.return_value = page([])
    return api


def global_feature(fid="g1", change_type="mining", onset="2026-08-14", end="2026-10-31",
                   pre_change=("forest_loss",)):
    """A global map polygon: no ts_start/ts_end, only Studio's date properties."""
    properties = {
        "post_change": change_type,
        "pre_change": list(pre_change),
        "oe_start_time": "2026-08-01T00:00:00Z",
        "oe_area_sq_km": 0.02,
        "change_score_max_num": 200,
    }
    if onset:
        properties["change_onset_time"] = f"{onset}T00:00:00Z"
    if end:
        properties["oe_end_time"] = f"{end}T00:00:00Z"
    return client.Feature.parse_obj(
        {"id": fid, "type": "Feature", "geometry": AREA, "properties": properties}
    )


def make_monitor(config, api, store, now=NOW):
    sender = SimpleNamespace(
        send=AsyncMock(side_effect=lambda events: [
            {"object_id": f"gundi-{index}"} for index, _ in enumerate(events)
        ]),
        update=AsyncMock(),
    )
    return GlobalMonitor("integration-1", config, api, store, sender, now)


def test_monthly_monitors_read_the_global_map_and_weekly_ones_submit(config):
    assert config.cadence == "monthly" and config.reads_global_map
    assert isinstance(monitor_for("i", config, AsyncMock()), GlobalMonitor)
    weekly = PullEventsConfig(
        area_of_interest=AREA, cadence="weekly", project_id=RESULT, model_id=RESULT,
        schedule_start="2026-12-08",
    )
    monitor = monitor_for("i", weekly, AsyncMock())
    assert type(monitor) is Monitor


def test_weekly_monitor_still_needs_its_project_model_and_start():
    with pytest.raises(ValueError, match="project_id, model_id, schedule_start"):
        PullEventsConfig(area_of_interest=AREA, cadence="weekly")


def test_form_offers_only_monthly_monitors():
    schema = PullEventsConfig.schema()
    ui = PullEventsConfig.ui_schema()
    hidden = {
        "project_id", "model_id", "viewer_config_id", "cadence", "schedule_start",
        "extra_prediction_on", "imagery_lag_days",
    }
    assert not hidden & set(schema["properties"])
    assert not hidden & set(schema.get("required", []))
    assert not hidden & set(ui) and not hidden & set(ui["ui:order"])
    assert set(ui["ui:order"]) - {"*"} <= set(schema["properties"])
    # A monitor saved with weekly settings still validates.
    saved = PullEventsConfig.parse_obj(
        {"area_of_interest": AREA, "project_id": RESULT, "cadence": "monthly"}
    )
    assert saved.reads_global_map


@pytest.mark.asyncio
async def test_monthly_monitor_submits_nothing(config, api, store):
    result = await make_monitor(config, api, store).submit()
    assert submit_was_idle(result)
    api.create_prediction.assert_not_called()
    assert store.value == {}


@pytest.mark.asyncio
async def test_collect_reads_the_current_result_once(config, api, store):
    api.search_features.return_value = page([global_feature()])
    monitor = make_monitor(config, api, store)
    result = await monitor.collect()
    assert result["events_sent"] == 1
    assert api.search_features.call_args.args[0] == RESULT
    (job,) = monitor.state.jobs
    assert (job.result_id, job.model_id) == (RESULT, GLOBAL_MODEL)
    assert job.prediction_id == "prediction-of-1111"
    assert job.reference_time == "2026-11-22T00:00:00Z"
    event = monitor.sender.send.call_args.args[0][0]
    details = event["event_details"]
    # The change window, where events and thumbnails read it for either kind.
    assert details["ts_start"] == "2026-08-14" and details["ts_end"] == "2026-10-31"
    assert event["recorded_at"].startswith("2026-08-14")
    assert details["oe_end_time"] == "2026-10-31T00:00:00+00:00"
    assert details["prediction_id"] == "prediction-of-1111"
    assert details["model_id"] == GLOBAL_MODEL
    # The change on Studio's Land Change page, in the result it was found in.
    assert details["olmoearth_link"].startswith(
        f"https://example.test/land-change?prediction_result={RESULT}"
        "&when=2026-08..2026-10&at=10.5"
    )
    # A short page completes the result; the next run has nothing to do.
    assert job.status == "complete"
    api.get_prediction_result.reset_mock()
    later = await make_monitor(config, api, store, NOW + dt.timedelta(hours=4)).collect()
    assert collect_was_idle(later)
    api.get_prediction_result.assert_not_called()


@pytest.mark.asyncio
async def test_next_month_updates_the_first_event(config, api, store, monkeypatch):
    api.search_features.return_value = page([global_feature()])
    await make_monitor(config, api, store).collect()
    # The next month's map finds the change again, grown into November.
    api.search_features.return_value = page([global_feature(end="2026-11-30")])
    monkeypatch.setattr(settings, "OLMOEARTH_GLOBAL_RESULT_ID", NEXT_RESULT)
    later = make_monitor(config, api, store, NOW + dt.timedelta(days=30))
    result = await later.collect()
    assert result["events_sent"] == 0 and result["events_updated"] == 1
    event_id, changes = later.sender.update.call_args.args
    assert event_id == "gundi-0"
    assert changes["event_details"]["prediction_result_id"] == NEXT_RESULT
    assert f"prediction_result={NEXT_RESULT}" in changes["event_details"]["olmoearth_link"]
    assert [job.result_id for job in later.state.jobs] == [RESULT, NEXT_RESULT]


@pytest.mark.asyncio
async def test_next_month_leaves_an_unchanged_change_and_its_answer(config, api, store, monkeypatch):
    # Each month's map looks back over the same years. A change it finds again as it
    # was sends nothing, so the answer a user gave on its event stays.
    api.search_features.return_value = page([global_feature()])
    await make_monitor(config, api, store).collect()
    monkeypatch.setattr(settings, "OLMOEARTH_GLOBAL_RESULT_ID", NEXT_RESULT)
    later = make_monitor(config, api, store, NOW + dt.timedelta(days=30))
    later.sender.update = AsyncMock()
    result = await later.collect()
    assert result["events_sent"] == 0 and result["events_updated"] == 0
    later.sender.update.assert_not_awaited()
    assert later.state.jobs[-1].status.value == "complete"


@pytest.mark.asyncio
async def test_a_new_result_waits_for_the_one_being_read(config, api, store, monkeypatch):
    # A full page: the first result is not finished after one run.
    api.search_features.return_value = page([global_feature("a"), global_feature("b")])
    await make_monitor(config, api, store).collect()
    monkeypatch.setattr(settings, "OLMOEARTH_GLOBAL_RESULT_ID", NEXT_RESULT)
    monitor = make_monitor(config, api, store)
    await monitor.collect()
    assert [job.result_id for job in monitor.state.jobs] == [RESULT]


@pytest.mark.asyncio
async def test_change_without_an_onset_starts_with_its_window(config, api, store):
    api.search_features.return_value = page([global_feature(onset=None, end=None)])
    monitor = make_monitor(config, api, store)
    await monitor.collect()
    details = monitor.sender.send.call_args.args[0][0]["event_details"]
    assert details["ts_start"] == "2026-08-01" and "ts_end" not in details


@pytest.mark.asyncio
async def test_unmonitored_change_types_are_skipped(config, api, store):
    api.search_features.return_value = page([global_feature(change_type="new_road")])
    monitor = make_monitor(config, api, store)
    assert (await monitor.collect())["events_sent"] == 0


@pytest.mark.asyncio
async def test_no_result_set_is_a_configuration_error(config, api, store, monkeypatch):
    monkeypatch.setattr(settings, "OLMOEARTH_GLOBAL_RESULT_ID", None)
    with pytest.raises(IntegrationConfigurationError, match="OLMOEARTH_GLOBAL_RESULT_ID"):
        await make_monitor(config, api, store).collect()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [403, 404])
async def test_unreadable_result_names_the_setting(config, api, store, status):
    api.get_prediction_result.side_effect = IntegrationBadResponseError(
        "no", status_code=status
    )
    with pytest.raises(IntegrationConfigurationError, match="OLMOEARTH_GLOBAL_RESULT_ID"):
        await make_monitor(config, api, store).collect()
    assert store.value == {} or not store.value.get("jobs")


@pytest.mark.asyncio
async def test_result_without_polygons_is_refused(config, api, store):
    api.get_prediction_result.side_effect = None
    api.get_prediction_result.return_value = global_result(formats=("png",))
    with pytest.raises(IntegrationConfigurationError, match="no polygons"):
        await make_monitor(config, api, store).collect()


@pytest.mark.asyncio
async def test_state_of_a_tasked_monitor_needs_a_reset(config, api, store):
    store.value = {"identity": {"base_url": "https://example.test", "project_id": RESULT}}
    with pytest.raises(IntegrationConfigurationError, match="Reset Monitor"):
        await make_monitor(config, api, store).collect()


@pytest.mark.asyncio
async def test_status_names_the_current_result(config, api, store):
    monitor = make_monitor(config, api, store)
    before = await monitor.status()
    assert before["global_result_id"] == RESULT and before["monitor_status"] is None
    api.search_features.return_value = page([global_feature()])
    await monitor.collect()
    after = await make_monitor(config, api, store).status()
    assert after["monitor_status"] == "complete"
    assert after["olmoearth_land_change_url"] == (
        f"https://example.test/land-change?prediction_result={RESULT}"
    )


def test_deployment_token_comes_first(monkeypatch):
    integration = SimpleNamespace(configurations=[])
    monkeypatch.setattr(settings, "OLMOEARTH_API_TOKEN", "deployment-token")
    assert api_token(integration, reads_global_map=True) == "deployment-token"
    # Authenticate checks the token it was given, or else the deployment's.
    given = AuthenticateConfig(api_token=SecretStr("given"))
    assert api_token(integration, given) == "given"
    assert api_token(integration, AuthenticateConfig()) == "deployment-token"


def test_the_deployment_token_never_acts_in_an_integrations_own_projects(monkeypatch):
    # Listing projects and models, and weekly monitors, use only the saved token:
    # the deployment's is shared by every organization.
    monkeypatch.setattr(settings, "OLMOEARTH_API_TOKEN", "deployment-token")
    monkeypatch.setattr(
        handlers, "get_auth_config", lambda integration: AuthenticateConfig(api_token=SecretStr("saved"))
    )
    assert api_token(object()) == "saved"
    monkeypatch.setattr(handlers, "get_auth_config", lambda integration: AuthenticateConfig())
    with pytest.raises(IntegrationConfigurationError, match="No OlmoEarth API token"):
        api_token(object())


def test_without_a_deployment_token_the_saved_one_is_used(monkeypatch):
    monkeypatch.setattr(settings, "OLMOEARTH_API_TOKEN", None)
    monkeypatch.setattr(
        handlers, "get_auth_config", lambda integration: AuthenticateConfig(api_token=SecretStr("saved"))
    )
    assert api_token(object(), reads_global_map=True) == "saved"
    monkeypatch.setattr(handlers, "get_auth_config", lambda integration: AuthenticateConfig())
    with pytest.raises(IntegrationConfigurationError, match="No OlmoEarth API token"):
        api_token(object(), reads_global_map=True)


def er_event(answer="No", prediction="prediction-of-1111", event_id="gundi-0"):
    return {
        "id": event_id,
        "geometry": AREA,
        "event_details": {
            "prediction_id": prediction, "feature_id": "g1", "oe_feedback_correct": answer,
        },
    }


@pytest.mark.asyncio
async def test_feedback_is_sent_once_and_updated_when_it_changes(config, api, store):
    api.create_feedback.side_effect = ["fb-1", "fb-2"]
    monitor = make_monitor(config, api, store)
    unanswered = {"id": "gundi-1", "geometry": AREA, "event_details": {"prediction_id": "p"}}
    first = await monitor.send_feedback([er_event(), unanswered])
    assert first == {"feedback_sent": 1, "feedback_updated": 0, "feedback_unchanged": 0}
    assert api.create_feedback.call_args.args[0]["rating"] == -1
    assert store.value["feedback"]["gundi-0"]["feedback_id"] == "fb-1"
    # The same answer again sends nothing.
    again = await make_monitor(config, api, store).send_feedback([er_event()])
    assert again["feedback_unchanged"] == 1 and api.create_feedback.call_count == 1
    # A changed answer updates the same feedback.
    changed = await make_monitor(config, api, store).send_feedback([er_event("Yes")])
    assert changed["feedback_updated"] == 1
    feedback_id, body = api.update_feedback.call_args.args
    assert feedback_id == "fb-1" and body["rating"] == 1
    # Once a later month updated the event, its answer is new feedback.
    later = await make_monitor(config, api, store).send_feedback(
        [er_event("Yes", prediction="prediction-of-2222")]
    )
    assert later["feedback_sent"] == 1
    assert store.value["feedback"]["gundi-0"] == {
        "feedback_id": "fb-2",
        "prediction_id": "prediction-of-2222",
        "fingerprint": store.value["feedback"]["gundi-0"]["fingerprint"],
    }


@pytest.mark.asyncio
async def test_feedback_sent_before_a_failure_is_kept(config, api, store):
    api.create_feedback.side_effect = ["fb-1", RuntimeError("offline")]
    with pytest.raises(RuntimeError):
        await make_monitor(config, api, store).send_feedback(
            [er_event(), er_event(event_id="gundi-1")]
        )
    assert list(store.value["feedback"]) == ["gundi-0"]


def test_monthly_monitors_read_the_global_map_with_weekly_offered(config, monkeypatch):
    from app.actions import configurations

    monkeypatch.setattr(configurations, "WEEKLY_MONITORS_ENABLED", True)
    assert config.reads_global_map
    assert isinstance(monitor_for("i", config, AsyncMock()), GlobalMonitor)


@pytest.mark.asyncio
async def test_lists_reach_the_event_as_text(config, api, store):
    api.search_features.return_value = page([global_feature(pre_change=("forest_loss", "bare"))])
    monitor = make_monitor(config, api, store)
    await monitor.collect()
    details = monitor.sender.send.call_args.args[0][0]["event_details"]
    assert details["pre_change"] == "forest_loss, bare"


@pytest.mark.asyncio
async def test_status_says_when_reading_a_result_stopped(config, api, store):
    monitor = make_monitor(config, api, store)
    await monitor.load()
    await monitor._start_next_job()
    monitor.state.jobs[0].status = "needs_export"
    monitor.state.jobs[0].error = "Result exceeds the feature search window."
    await monitor.save()
    status = await make_monitor(config, api, store).status()
    assert "stopped (needs_export)" in status["next_step"]
    assert "feature search window" in status["next_step"]


@pytest.mark.asyncio
async def test_unset_result_still_delivers_waiting_thumbnails(config, api, store, monkeypatch):
    monitor = make_monitor(config, api, store)
    monitor.deliver_thumbnails = AsyncMock(return_value=2)
    monkeypatch.setattr(settings, "OLMOEARTH_GLOBAL_RESULT_ID", None)
    with pytest.raises(IntegrationConfigurationError, match="OLMOEARTH_GLOBAL_RESULT_ID"):
        await monitor.collect()
    monitor.deliver_thumbnails.assert_awaited_once()
