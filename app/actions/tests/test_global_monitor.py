"""Monthly monitors read the global land change map from its CDN instead of submitting predictions."""

import datetime as dt
import json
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
from app.olmoearth import client, land_change
from app.olmoearth.delivery import GundiDeliveryError
from app.olmoearth.detection import Detection
from app.services.errors import IntegrationBadResponseError, IntegrationConfigurationError

from .test_olmoearth import AREA, MemoryState

NOW = dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc)
RESULT = "11111111-1111-1111-1111-111111111111"
RUN = "20261201"
NEXT_RUN = "20270101"


@pytest.fixture
def config():
    return PullEventsConfig(
        area_of_interest=AREA, select_all_types=False, post_change_types=["mining"]
    )


@pytest.fixture
def store():
    return MemoryState()


class Cdn:
    """Stands in for the land change CDN: published runs and their detections."""

    def __init__(self):
        self.newest = RUN
        self.detections = {RUN: [], NEXT_RUN: []}
        self.reads = []

    def run(self, run_id):
        return land_change.LandChangeRun(
            id=run_id, run_date=dt.date(2026, 11, 22), manifest={}
        )

    async def find_run(self, base_url, pinned=None):
        run_id = pinned or self.newest
        if run_id is None:
            raise IntegrationConfigurationError(f"No land change run is published at {base_url}/.")
        return self.run(run_id)

    async def read_detections(self, base_url, run, area, selected_types, changes_since=None):
        self.reads.append(run.id)
        wanted = land_change.wanted_change_types(selected_types)
        return [
            d for d in self.detections[run.id] if wanted is None or d.change_type in wanted
        ]


@pytest.fixture(autouse=True)
def cdn(monkeypatch):
    cdn = Cdn()
    monkeypatch.setattr(land_change, "find_run", cdn.find_run)
    monkeypatch.setattr(land_change, "read_detections", cdn.read_detections)
    monkeypatch.setattr(settings, "OLMOEARTH_LAND_CHANGE_RUN", None)
    monkeypatch.setattr(monitor_module, "FEATURE_PAGE_SIZE", 2)
    monkeypatch.setattr(monitor_module, "PAGES_PER_POLL", 1)
    monkeypatch.setattr(monitor_module, "log_action_activity", AsyncMock())
    return cdn


@pytest.fixture
def api():
    api = AsyncMock(spec=client.OlmoEarthClient)
    api.base_url = "https://example.test"
    return api


def detection(fid="a", change_type="new_mining_or_quarry", start="2026-08-01",
              end="2026-10-31", pixels=10, pre_change=("forest_loss",), x=10.5):
    """A detection as land_change builds one from the counts."""
    return Detection(
        id=f"{change_type}:16-{fid}",
        geometry={
            "type": "Polygon",
            "coordinates": [[[x, 10.4], [x + .01, 10.4], [x + .01, 10.41], [x, 10.41], [x, 10.4]]],
        },
        change_type=change_type,
        changed_on=dt.date.fromisoformat(start),
        # The tile it lies in, as land_change names its sites.
        sites=(land_change.tile_site_at(x + .005, 10.405),),
        properties={
            "post_change": change_type,
            "pre_change": list(pre_change),
            "ts_start": start,
            "ts_end": end,
            "changed_pixels": pixels,
            "confidence_pct": 80,
            "change_score_max_num": 204,
            "oe_area_sq_km": pixels / 10000,
            "oe_land_change_run": RUN,
        },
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
async def test_collect_reads_the_newest_run_once(config, api, store, cdn):
    cdn.detections[RUN] = [detection()]
    monitor = make_monitor(config, api, store)
    result = await monitor.collect()
    assert result["events_sent"] == 1
    (job,) = monitor.state.jobs
    assert (job.result_id, job.prediction_id, job.model_id) == (RUN, RUN, GLOBAL_MODEL)
    assert job.reference_time == "2026-11-22"
    event = monitor.sender.send.call_args.args[0][0]
    details = event["event_details"]
    # The change window, where events and thumbnails read it for either kind.
    assert details["ts_start"] == "2026-08-01" and details["ts_end"] == "2026-10-31"
    assert event["recorded_at"].startswith("2026-08-01")
    assert details["oe_end_time"] == "2026-10-31T00:00:00+00:00"
    assert details["area_sq_km"] == 0.001
    assert details["prediction_id"] == RUN and details["model_id"] == GLOBAL_MODEL
    # The change on Studio's Land Change page, in the run it was found in.
    assert details["olmoearth_link"].startswith(
        f"https://example.test/land-change?run={RUN}&when=2026-08..2026-10&at=10.5"
    )
    # A short page completes the run; the next collect has nothing to do.
    assert job.status == "complete"
    later = await make_monitor(config, api, store, NOW + dt.timedelta(hours=4)).collect()
    assert collect_was_idle(later)
    assert cdn.reads == [RUN]
    api.search_features.assert_not_called()


@pytest.mark.asyncio
async def test_next_month_updates_the_first_event(config, api, store, cdn):
    cdn.detections[RUN] = [detection()]
    await make_monitor(config, api, store).collect()
    # The next month's map finds the change again, grown into November.
    cdn.detections[NEXT_RUN] = [detection(end="2026-11-30", pixels=25)]
    cdn.newest = NEXT_RUN
    later = make_monitor(config, api, store, NOW + dt.timedelta(days=30))
    result = await later.collect()
    assert result["events_sent"] == 0 and result["events_updated"] == 1
    event_id, changes = later.sender.update.call_args.args
    assert event_id == "gundi-0"
    assert changes["event_details"]["prediction_result_id"] == NEXT_RUN
    assert f"run={NEXT_RUN}" in changes["event_details"]["olmoearth_link"]
    assert [job.result_id for job in later.state.jobs] == [RUN, NEXT_RUN]


@pytest.mark.asyncio
async def test_next_month_leaves_an_unchanged_change_and_its_answer(config, api, store, cdn):
    # Each month's map looks back over the same years. A change it finds again as it
    # was sends nothing, so the answer a user gave on its event stays.
    cdn.detections[RUN] = cdn.detections[NEXT_RUN] = [detection()]
    await make_monitor(config, api, store).collect()
    cdn.newest = NEXT_RUN
    later = make_monitor(config, api, store, NOW + dt.timedelta(days=30))
    result = await later.collect()
    assert result["events_sent"] == 0 and result["events_updated"] == 0
    later.sender.update.assert_not_awaited()
    assert later.state.jobs[-1].status.value == "complete"


@pytest.mark.asyncio
async def test_a_new_run_waits_for_the_one_being_read(config, api, store, cdn):
    # A full page: the first run is not finished after one collect.
    cdn.detections[RUN] = [detection("a"), detection("b", x=10.7), detection("c", x=10.9)]
    await make_monitor(config, api, store).collect()
    cdn.newest = NEXT_RUN
    monitor = make_monitor(config, api, store)
    result = await monitor.collect()
    assert [job.result_id for job in monitor.state.jobs] == [RUN]
    # The rest of the first run, read on from where the last collect stopped.
    assert result["events_sent"] == 1 and monitor.state.jobs[0].status == "complete"
    assert cdn.reads == [RUN, RUN]
    await monitor.collect()
    assert [job.result_id for job in monitor.state.jobs] == [RUN, NEXT_RUN]


@pytest.mark.asyncio
async def test_unmonitored_change_types_are_skipped(config, api, store, cdn):
    cdn.detections[RUN] = [detection(change_type="new_road")]
    monitor = make_monitor(config, api, store)
    assert (await monitor.collect())["events_sent"] == 0


@pytest.mark.asyncio
async def test_no_published_run_is_a_configuration_error(config, api, store, cdn):
    cdn.newest = None
    with pytest.raises(IntegrationConfigurationError, match="No land change run"):
        await make_monitor(config, api, store).collect()


@pytest.mark.asyncio
async def test_a_pinned_run_is_read(config, api, store, cdn, monkeypatch):
    cdn.detections[NEXT_RUN] = [detection()]
    cdn.newest = NEXT_RUN
    monkeypatch.setattr(settings, "OLMOEARTH_LAND_CHANGE_RUN", RUN)
    monitor = make_monitor(config, api, store)
    await monitor.collect()
    assert [job.result_id for job in monitor.state.jobs] == [RUN]


def tasked_state(**extra):
    """What a monthly monitor saved when it submitted its own predictions."""
    from app.actions.tasked_state import Job, MonitorState
    from app.olmoearth.ledger import AlertRecord

    state = MonitorState(
        identity={"base_url": "https://example.test", "project_id": RESULT},
        generation=2,
        jobs=[
            Job(name="old", submitted_at=NOW, prediction_id="p-old", reference_time="x",
                selected_types=["mining"], result_id="r-old", status="complete"),
            Job(name="live", submitted_at=NOW, prediction_id="p-live", reference_time="x",
                selected_types=["mining"], result_id="r-live", status="collecting"),
        ],
        **extra,
    )
    return json.loads(state.json())


@pytest.mark.asyncio
async def test_a_tasked_monthly_monitor_is_taken_over(config, api, store, cdn):
    from app.olmoearth.change_events import geohash

    # A mining change a tasked prediction already sent, keyed as the tasked monitor
    # keyed it: a geohash cell and the tasked model's name. The global map finds it
    # again in the tile holding that cell, as new_mining_or_quarry.
    found = detection()
    key = f"gh7:{geohash(10.405, 10.505, 7)}:mining"
    store.value = tasked_state(alerts={key: {
        "first_sent_at": NOW.isoformat(), "last_run_id": "p-old",
        "gundi_event_id": "er-1", "external_event_id": "x-1",
    }})
    cdn.detections[RUN] = [found]
    monitor = make_monitor(config, api, store)
    result = await monitor.collect()
    # Updated, not sent again.
    assert result["events_sent"] == 0 and result["events_updated"] == 1
    assert monitor.sender.update.call_args.args[0] == "er-1"
    jobs = {job.name: job for job in monitor.state.jobs}
    assert jobs["live"].status == "failed" and "global land change map" in jobs["live"].error
    assert jobs[f"land-change:{RUN}"].status == "complete"
    assert monitor.state.identity["source"] == "global_land_change"
    assert monitor.state.generation == 2
    assert list(monitor.state.alerts) == [f"{found.sites[0]}:new_mining_or_quarry"]
    logged = monitor_module.log_action_activity.call_args_list[0].args[2]
    assert "now reads OlmoEarth's global land change map" in logged and "p-live" in logged


@pytest.mark.asyncio
async def test_alerts_are_rekeyed_only_once_the_page_waiting_for_them_is_delivered(config, api, store, cdn):
    from app.olmoearth.change_events import geohash

    key = f"gh7:{geohash(10.405, 10.505, 7)}:mining"
    waiting = {"title": "waiting", "event_details": {
        "site_id": key.rsplit(":", 1)[0], "change_outcome": "mining", "external_event_id": "x-1",
    }}
    store.value = tasked_state(
        alerts={key: {"first_sent_at": NOW.isoformat(), "last_run_id": "p-live", "external_event_id": "x-1"}},
        outbox={"job_name": "live", "events": [waiting], "next_offset": 1, "complete": True},
    )
    monitor = make_monitor(config, api, store)
    monitor.sender.send = AsyncMock(side_effect=GundiDeliveryError("down"))
    with pytest.raises(GundiDeliveryError):
        await monitor.collect()
    # Still under its old key, where the pending event will look for it.
    assert key in store.value["alerts"]
    monitor = make_monitor(config, api, store)
    await monitor.collect()
    (record,) = monitor.state.alerts.values()
    # The delivered event's ID was recorded before the key moved.
    assert record.gundi_event_id == "gundi-0"
    assert list(monitor.state.alerts) == [f"{detection().sites[0]}:new_mining_or_quarry"]


@pytest.mark.asyncio
async def test_a_taken_over_page_is_still_delivered(config, api, store, cdn):
    # A page the tasked monitor had not delivered yet goes out; its job stays stopped.
    store.value = tasked_state(outbox={
        "job_name": "live", "events": [{"title": "waiting", "event_details": {}}],
        "next_offset": 100, "complete": False,
    })
    monitor = make_monitor(config, api, store)
    result = await monitor.collect()
    assert monitor.sender.send.call_args_list[0].args[0] == [{"title": "waiting", "event_details": {}}]
    assert result["events_sent"] == 1
    live = next(job for job in monitor.state.jobs if job.name == "live")
    assert live.status == "failed" and live.offset == 100


@pytest.mark.asyncio
async def test_state_from_another_environment_needs_a_reset(config, api, store):
    store.value = {"identity": {"base_url": "https://elsewhere.test", "project_id": RESULT}}
    with pytest.raises(IntegrationConfigurationError, match="Reset Monitor"):
        await make_monitor(config, api, store).collect()
    store.value = {"identity": {"base_url": "https://elsewhere.test", "source": "global_land_change"}}
    with pytest.raises(IntegrationConfigurationError, match="Reset Monitor"):
        await make_monitor(config, api, store).collect()


@pytest.mark.asyncio
async def test_a_dropped_update_is_sent_again_next_month(config, api, store, cdn):
    cdn.detections[RUN] = [detection()]
    await make_monitor(config, api, store).collect()
    grown = detection(end="2026-11-30", pixels=25)
    cdn.detections[NEXT_RUN] = [grown]
    cdn.newest = NEXT_RUN
    failing = make_monitor(config, api, store, NOW + dt.timedelta(days=30))
    failing.sender.update = AsyncMock(side_effect=IntegrationBadResponseError("bad", status_code=400))
    assert (await failing.collect())["events_updated"] == 0
    # The month after finds the change as it was: the event never got it, so it goes again.
    cdn.detections["20270201"] = [grown]
    cdn.newest = "20270201"
    later = make_monitor(config, api, store, NOW + dt.timedelta(days=60))
    assert (await later.collect())["events_updated"] == 1


@pytest.mark.asyncio
async def test_status_names_the_newest_run(config, api, store, cdn):
    monitor = make_monitor(config, api, store)
    before = await monitor.status()
    assert before["land_change_run"] == RUN and before["monitor_status"] is None
    assert before["land_change_run_date"] == "2026-11-22"
    cdn.detections[RUN] = [detection()]
    await monitor.collect()
    after = await make_monitor(config, api, store).status()
    assert after["monitor_status"] == "complete"
    assert after["olmoearth_land_change_url"] == f"https://example.test/land-change?run={RUN}"


@pytest.mark.asyncio
async def test_status_names_an_earlier_run_still_being_read(config, api, store, cdn):
    cdn.detections[RUN] = [detection("a"), detection("b", x=10.7), detection("c", x=10.9)]
    await make_monitor(config, api, store).collect()
    cdn.newest = NEXT_RUN
    status = await make_monitor(config, api, store).status()
    assert status["reading_run"] == RUN and status["monitor_status"] == "collecting"
    assert status["offset"] == 2
    assert f"still reading run {RUN}; run {NEXT_RUN} is read after it" in status["next_step"]


@pytest.mark.asyncio
async def test_status_counts_only_runs(config, api, store):
    store.value = tasked_state()
    status = await make_monitor(config, api, store).status()
    assert status["runs_read"] == 0 and status["reading_run"] is None


@pytest.mark.asyncio
async def test_status_without_a_published_run_says_so(config, api, store, cdn):
    cdn.newest = None
    status = await make_monitor(config, api, store).status()
    assert status["land_change_run"] is None and "No land change run" in status["next_step"]


TRUSTED = "https://olmoearth.allenai.org"


@pytest.fixture
def deployment(monkeypatch):
    monkeypatch.setattr(settings, "OLMOEARTH_API_TOKEN_FILE", None)
    monkeypatch.setattr(settings, "OLMOEARTH_API_TOKEN", "deployment-token")
    monkeypatch.setattr(settings, "OLMOEARTH_API_TOKEN_ORIGINS", [TRUSTED])


def integration_at(base_url=TRUSTED):
    return SimpleNamespace(configurations=[], base_url=base_url)


def saved(monkeypatch, token=None):
    config = AuthenticateConfig(api_token=token)
    monkeypatch.setattr(handlers, "get_auth_config", lambda integration: config)


def test_deployment_token_comes_first(deployment, monkeypatch):
    saved(monkeypatch, "saved")
    assert api_token(integration_at(), reads_global_map=True) == "deployment-token"
    assert api_token(integration_at(TRUSTED + "/"), reads_global_map=True) == "deployment-token"
    # Authenticate checks the token it was given, or else the deployment's.
    given = AuthenticateConfig(api_token=SecretStr("given"))
    assert api_token(integration_at(), given) == "given"
    assert api_token(integration_at(), AuthenticateConfig()) == "deployment-token"


@pytest.mark.parametrize("base_url", [
    "https://attacker.test", "http://olmoearth.allenai.org", "https://olmoearth.allenai.org.evil.test",
    "https://olmoearth.allenai.org:8443", None,
])
def test_the_deployment_token_goes_only_to_trusted_origins(deployment, monkeypatch, base_url):
    # The integration's owner sets its base URL; the shared token never follows it
    # elsewhere. A saved token is used, or the action stops.
    saved(monkeypatch, "saved")
    assert api_token(integration_at(base_url), reads_global_map=True) == "saved"
    saved(monkeypatch)
    with pytest.raises(IntegrationConfigurationError, match="No OlmoEarth API token"):
        api_token(integration_at(base_url), reads_global_map=True)
    with pytest.raises(IntegrationConfigurationError, match="No OlmoEarth API token"):
        api_token(integration_at(base_url), AuthenticateConfig())


def test_the_deployment_token_never_acts_in_an_integrations_own_projects(deployment, monkeypatch):
    # Listing projects and models, and weekly monitors, use only the saved token:
    # the deployment's is shared by every organization.
    saved(monkeypatch, "saved")
    assert api_token(integration_at()) == "saved"
    saved(monkeypatch)
    with pytest.raises(IntegrationConfigurationError, match="No OlmoEarth API token"):
        api_token(integration_at())


def test_without_a_deployment_token_the_saved_one_is_used(monkeypatch):
    monkeypatch.setattr(settings, "OLMOEARTH_API_TOKEN_FILE", None)
    monkeypatch.setattr(settings, "OLMOEARTH_API_TOKEN", None)
    saved(monkeypatch, "saved")
    assert api_token(integration_at(), reads_global_map=True) == "saved"
    saved(monkeypatch)
    with pytest.raises(IntegrationConfigurationError, match="No OlmoEarth API token"):
        api_token(integration_at(), reads_global_map=True)


@pytest.mark.parametrize("blank", ["", "   ", SecretStr("")])
def test_a_blank_saved_token_is_no_token(deployment, monkeypatch, blank):
    # The portal's password field submits "" when left empty.
    assert AuthenticateConfig(api_token=blank).api_token is None
    saved(monkeypatch, blank)
    assert api_token(integration_at(), AuthenticateConfig(api_token=blank)) == "deployment-token"
    monkeypatch.setattr(settings, "OLMOEARTH_API_TOKEN", None)
    with pytest.raises(IntegrationConfigurationError, match="No OlmoEarth API token"):
        api_token(integration_at(), reads_global_map=True)


@pytest.fixture
def token_file(deployment, monkeypatch, tmp_path):
    path = tmp_path / "value"
    path.write_text("file-token\n")
    monkeypatch.setattr(settings, "OLMOEARTH_API_TOKEN_FILE", str(path))
    return path


def test_the_deployment_token_is_read_from_its_file(token_file):
    # The file wins over the token in the environment, which it replaces.
    assert api_token(integration_at(), reads_global_map=True) == "file-token"
    assert api_token(integration_at(), AuthenticateConfig()) == "file-token"


def test_a_replaced_token_file_is_picked_up_without_a_restart(token_file):
    assert api_token(integration_at(), reads_global_map=True) == "file-token"
    token_file.write_text("newer-token")
    assert api_token(integration_at(), reads_global_map=True) == "newer-token"


@pytest.mark.parametrize("break_file", [
    lambda path: path.unlink(),
    lambda path: path.write_text(" \n"),
    lambda path: path.write_bytes(b"\xff\xfe"),
])
def test_an_unreadable_token_file_stops_the_action(token_file, monkeypatch, break_file):
    # Neither the environment's token nor the saved one stands in for it, and the
    # message names no path.
    break_file(token_file)
    saved(monkeypatch, "saved")
    with pytest.raises(IntegrationConfigurationError) as raised:
        api_token(integration_at(), reads_global_map=True)
    assert str(token_file) not in str(raised.value)
    assert "could not be read" in str(raised.value)
    with pytest.raises(IntegrationConfigurationError, match="could not be read"):
        api_token(integration_at(), AuthenticateConfig())


def test_an_unreadable_token_file_leaves_other_actions_alone(token_file, monkeypatch):
    # Actions that never use the deployment's token never read its file.
    token_file.unlink()
    saved(monkeypatch, "saved")
    assert api_token(integration_at()) == "saved"
    given = AuthenticateConfig(api_token=SecretStr("given"))
    assert api_token(integration_at(), given) == "given"
    assert api_token(integration_at("https://attacker.test"), reads_global_map=True) == "saved"


def test_monthly_monitors_read_the_global_map_with_weekly_offered(config, monkeypatch):
    from app.actions import configurations

    monkeypatch.setattr(configurations, "WEEKLY_MONITORS_ENABLED", True)
    assert config.reads_global_map
    assert isinstance(monitor_for("i", config, AsyncMock()), GlobalMonitor)


@pytest.mark.asyncio
async def test_lists_reach_the_event_as_text(config, api, store, cdn):
    cdn.detections[RUN] = [detection(pre_change=("forest_loss", "bare"))]
    monitor = make_monitor(config, api, store)
    await monitor.collect()
    details = monitor.sender.send.call_args.args[0][0]["event_details"]
    assert details["pre_change"] == "forest_loss, bare"


@pytest.mark.asyncio
async def test_status_says_when_reading_a_run_stopped(config, api, store):
    monitor = make_monitor(config, api, store)
    await monitor.load()
    await monitor._start_next_job()
    monitor.state.jobs[0].status = "failed"
    monitor.state.jobs[0].error = "Gundi refused the page."
    await monitor.save()
    status = await make_monitor(config, api, store).status()
    assert "stopped (failed)" in status["next_step"]
    assert "Gundi refused the page" in status["next_step"]


@pytest.mark.asyncio
async def test_no_run_still_delivers_waiting_thumbnails(config, api, store, cdn):
    monitor = make_monitor(config, api, store)
    monitor.deliver_thumbnails = AsyncMock(return_value=2)
    cdn.newest = None
    with pytest.raises(IntegrationConfigurationError, match="No land change run"):
        await monitor.collect()
    monitor.deliver_thumbnails.assert_awaited_once()


def test_a_monthly_monitor_without_any_token_still_gets_a_client(monkeypatch):
    from app.actions.handlers import client_for

    monkeypatch.setattr(settings, "OLMOEARTH_API_TOKEN", None)
    saved(monkeypatch)
    integration = integration_at()
    api = client_for(integration, reads_global_map=True)
    assert not api.has_token and "authorization" not in api._client.headers
    # Weekly monitors and project lists still need one.
    with pytest.raises(IntegrationConfigurationError, match="No OlmoEarth API token"):
        client_for(integration)


@pytest.mark.asyncio
async def test_without_a_token_api_calls_are_refused():
    api = client.OlmoEarthClient(base_url="https://example.test", api_token=None, allow_no_token=True)
    with pytest.raises(IntegrationConfigurationError, match="No OlmoEarth API token"):
        await api.search_scenes({})
    with pytest.raises(IntegrationConfigurationError, match="No API token"):
        client.OlmoEarthClient(base_url="https://example.test", api_token=None)


@pytest.mark.asyncio
async def test_without_a_token_events_go_out_and_thumbnails_are_skipped(api, store, cdn):
    api.has_token = False
    config = PullEventsConfig(
        area_of_interest=AREA, select_all_types=False, post_change_types=["mining"],
        include_thumbnails=True,
    )
    cdn.detections[RUN] = [detection()]
    monitor = make_monitor(config, api, store)
    result = await monitor.collect()
    assert result["events_sent"] == 1 and result["thumbnails_pending"] == 0
    assert monitor.state.thumbnails == []
    api.search_scenes.assert_not_called()
    logged = monitor_module.log_action_activity.call_args_list[-1].args[2]
    assert "Satellite attachments skipped for 1 event(s)" in logged


@pytest.mark.asyncio
async def test_select_all_reads_every_type_the_map_holds(api, store, cdn):
    cdn.detections[RUN] = [detection(change_type="burned")]
    config = PullEventsConfig(area_of_interest=AREA)
    monitor = make_monitor(config, api, store)
    assert (await monitor.collect())["events_sent"] == 1
    assert monitor.state.jobs[0].selected_types == [land_change.EVERY_CHANGE_TYPE]


@pytest.mark.asyncio
async def test_an_area_too_large_starts_no_run(api, store, cdn):
    config = PullEventsConfig(area_of_interest={
        "type": "Polygon",
        "coordinates": [[[10, 10], [15, 10], [15, 15], [10, 15], [10, 10]]],
    })
    monitor = make_monitor(config, api, store)
    with pytest.raises(IntegrationConfigurationError, match="too large"):
        await monitor.collect()
    assert monitor.state.jobs == [] and cdn.reads == []


@pytest.mark.asyncio
async def test_an_unreadable_run_still_delivers_waiting_thumbnails(config, api, store, cdn, monkeypatch):
    async def unreadable(base_url, pinned=None):
        raise IntegrationBadResponseError("Land change run 20270101 has a manifest that cannot be read.")

    monkeypatch.setattr(land_change, "find_run", unreadable)
    monitor = make_monitor(config, api, store)
    monitor.deliver_thumbnails = AsyncMock(return_value=0)
    with pytest.raises(IntegrationBadResponseError, match="manifest"):
        await monitor.collect()
    monitor.deliver_thumbnails.assert_awaited_once()


def test_an_unreadable_token_file_does_not_run_a_monthly_monitor_without_a_token(
    token_file, monkeypatch
):
    # A monthly monitor runs without a token when there is none anywhere, but a
    # token file that cannot be read is a fault to report.
    token_file.unlink()
    saved(monkeypatch)
    with pytest.raises(IntegrationConfigurationError, match="could not be read"):
        handlers.client_for(integration_at(), reads_global_map=True)


def edge_cell():
    """A geohash cell lying across the edge between two tiles, north to south (east
    to west, cells line up with tiles), with those tiles' sites."""
    from app.olmoearth.change_events import geohash, geohash_bounds

    x, y = 34900, 30900
    west, _, east, north = land_change.xy_bounds(x, y, land_change.DETECTION_LEVEL)
    cell = geohash(north, (west + east) / 2, 7)
    _, south, _, top = geohash_bounds(cell)
    home = land_change.tile_site_at((west + east) / 2, (south + top) / 2)
    both = {f"tile:16-{x}-{y - 1}", f"tile:16-{x}-{y}"}
    (other,) = both - {home}
    return cell, home, other


def rekeyed(alerts):
    from app.actions.tasked_state import MonitorState

    monitor = GlobalMonitor("integration-1", None, None, None, None, NOW)
    monitor.state = MonitorState(identity={}, alerts=alerts)
    monitor._rekey_position_alerts()
    return monitor.state.alerts


def old_alert(event_id="er-1"):
    return {"first_sent_at": NOW.isoformat(), "last_run_id": "p", "gundi_event_id": event_id}


def test_an_alert_on_a_tile_edge_is_reached_from_both_tiles():
    from app.olmoearth.change_events import site_of

    cell, home, other = edge_cell()
    alerts = rekeyed({f"gh7:{cell}:new_road": old_alert()})
    assert sorted(alerts) == sorted([f"{home}:new_road", f"{other}:new_road"])
    assert alerts[f"{home}:new_road"].gundi_event_id == "er-1"
    # The other tile only points to it, so the change is one record and one event.
    assert alerts[f"{other}:new_road"].same_as == home
    there = Detection(id="d", geometry={}, change_type="new_road", changed_on=NOW.date(),
                      properties={}, sites=(other,))
    assert site_of(there, "gh7:elsewhere", alerts) == home
    # A cell inside one tile gets no pointer, and re-keying again changes nothing.
    assert len(rekeyed({f"gh7:{geohash_in_one_tile()}:new_road": old_alert()})) == 1
    assert rekeyed(dict(alerts)) == alerts


def geohash_in_one_tile():
    from app.olmoearth.change_events import geohash

    return geohash(10.405, 10.505, 7)


def test_alerts_that_cannot_move_stay_as_they_are():
    cell = geohash_in_one_tile()
    tile = land_change.tile_site_at(10.505, 10.405)
    alerts = rekeyed({
        "gh7:not-one:mining": old_alert("er-odd"),
        f"{tile}:new_road": old_alert("er-there"),
        f"gh7:{cell}:new_road": old_alert("er-late"),
    })
    assert {key: record.gundi_event_id for key, record in alerts.items()} == {
        "gh7:not-one:mining": "er-odd",
        f"{tile}:new_road": "er-there",
        f"gh7:{cell}:new_road": "er-late",
    }


def test_a_pointer_to_a_record_that_is_gone_stands_for_nothing(config):
    from app.olmoearth.change_events import plan_events
    from app.olmoearth.ledger import AlertRecord

    found = detection()
    key = f"{found.sites[0]}:{found.change_type}"
    alerts = {key: AlertRecord(first_sent_at=NOW, last_run_id="p", same_as="tile:16-1-1")}
    monitor = GlobalMonitor("integration-1", config, SimpleNamespace(base_url="https://example.test"),
                            None, None, NOW)
    context = monitor._event_context(SimpleNamespace(
        prediction_id=RUN, result_id=RUN, model_id="m", reference_time="x", viewer_config_id=None))
    events, updates = plan_events([found], context, alerts)
    assert len(events) == 1 and updates == [] and alerts[key].same_as is None


GONE = [
    IntegrationConfigurationError("Land change run 20261201 has no published counts."),
    IntegrationBadResponseError("Land change run 20261201 has a manifest that cannot be read."),
    IntegrationBadResponseError("Could not read a counts file (404).", status_code=404),
]
HOURS = dt.timedelta(hours=1)


async def start_reading(config, api, store, cdn):
    """A run read part of the way: one page of three detections is sent."""
    cdn.detections[RUN] = [detection("a"), detection("b", x=10.7), detection("c", x=10.9)]
    await make_monitor(config, api, store).collect()


def unreadable(error):
    async def read_detections(base_url, run, *args):
        raise error

    return read_detections


@pytest.mark.asyncio
@pytest.mark.parametrize("error", GONE)
async def test_a_run_that_stays_unreadable_is_stopped(config, api, store, cdn, monkeypatch, error):
    await start_reading(config, api, store, cdn)
    monkeypatch.setattr(land_change, "read_detections", unreadable(error))
    # It may be put right, so for a day it is only reported, however many runs
    # (scheduled, or redelivered within minutes) find it so.
    for hours in (0, 0, 0, 0, 0, 0, 0, 4, 23):
        with pytest.raises(type(error)):
            await make_monitor(config, api, store, NOW + hours * HOURS).collect()
        (job,) = store_jobs(store)
        assert job.status == "collecting" and job.unreadable_since == NOW
    monitor = make_monitor(config, api, store, NOW + 24 * HOURS)
    result = await monitor.collect()
    assert result["job"]["status"] == "failed" and result["job"]["error"] == error.message
    logged = monitor_module.log_action_activity.call_args_list[-1].args[2]
    assert logged.startswith(f"Land change run {RUN} stopped (failed)")
    # The next run is read, now that no job is active.
    cdn.newest = NEXT_RUN
    monkeypatch.setattr(land_change, "read_detections", cdn.read_detections)
    await make_monitor(config, api, store, NOW + 28 * HOURS).collect()
    assert [job.result_id for job in store_jobs(store)] == [RUN, NEXT_RUN]


@pytest.mark.asyncio
async def test_a_run_that_becomes_readable_again_is_read_on(config, api, store, cdn, monkeypatch):
    await start_reading(config, api, store, cdn)
    monkeypatch.setattr(land_change, "read_detections", unreadable(GONE[0]))
    with pytest.raises(IntegrationConfigurationError):
        await make_monitor(config, api, store).collect()
    monkeypatch.setattr(land_change, "read_detections", cdn.read_detections)
    result = await make_monitor(config, api, store, NOW + 4 * HOURS).collect()
    assert result["events_sent"] == 1
    (job,) = store_jobs(store)
    assert job.status == "complete" and job.unreadable_since is None


@pytest.mark.asyncio
async def test_a_stopped_run_is_read_on_once_it_can_be_read(config, api, store, cdn, monkeypatch):
    await start_reading(config, api, store, cdn)
    monkeypatch.setattr(land_change, "read_detections", unreadable(GONE[0]))
    with pytest.raises(IntegrationConfigurationError):
        await make_monitor(config, api, store).collect()
    await make_monitor(config, api, store, NOW + 24 * HOURS).collect()
    assert store_jobs(store)[0].status == "failed"
    status = await make_monitor(config, api, store, NOW + 25 * HOURS).status()
    assert "read on if it can be read again" in status["next_step"]
    # Still unreadable: asked quietly, and nothing changes.
    monitor_module.log_action_activity.reset_mock()
    quiet = await make_monitor(config, api, store, NOW + 28 * HOURS).collect()
    assert collect_was_idle(quiet) and store_jobs(store)[0].status == "failed"
    monitor_module.log_action_activity.assert_not_called()
    # Put right while it is still the newest run: read on from where it stopped.
    monkeypatch.setattr(land_change, "read_detections", cdn.read_detections)
    result = await make_monitor(config, api, store, NOW + 32 * HOURS).collect()
    assert result["events_sent"] == 1
    (job,) = store_jobs(store)
    assert job.status == "complete" and job.error is None and job.unreadable_since is None
    assert "can be read again" in monitor_module.log_action_activity.call_args_list[0].args[2]


@pytest.mark.asyncio
async def test_a_job_stopped_for_another_reason_is_not_read_again(config, api, store, cdn):
    await start_reading(config, api, store, cdn)
    state = store.value
    state["jobs"][0].update(status="failed", error="At offset 2: a bad detection")
    store.value = state
    result = await make_monitor(config, api, store, NOW + 4 * HOURS).collect()
    assert collect_was_idle(result) and store_jobs(store)[0].status == "failed"
    assert cdn.reads == [RUN]


@pytest.mark.asyncio
async def test_an_unreadable_run_still_sends_waiting_thumbnails(config, api, store, cdn, monkeypatch):
    await start_reading(config, api, store, cdn)
    monkeypatch.setattr(land_change, "read_detections", unreadable(GONE[2]))
    monitor = make_monitor(config, api, store)
    monitor.deliver_thumbnails = AsyncMock(return_value=0)
    with pytest.raises(IntegrationBadResponseError, match="404"):
        await monitor.collect()
    monitor.deliver_thumbnails.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_run_the_cdn_fails_to_serve_is_tried_again(config, api, store, cdn, monkeypatch):
    async def failing(base_url, run, *args):
        raise IntegrationBadResponseError("Could not read a counts file (503).", status_code=503)

    monkeypatch.setattr(land_change, "read_detections", failing)
    monitor = make_monitor(config, api, store)
    with pytest.raises(IntegrationBadResponseError, match="503"):
        await monitor.collect()
    assert monitor.state.jobs[0].status == "collecting"


def store_jobs(store):
    from app.actions.tasked_state import MonitorState

    return MonitorState.parse_obj(store.value).jobs


@pytest.mark.parametrize("base_url", ["https://olmoearth.allenai.org:abc", "https://[::1"])
def test_a_malformed_base_url_gets_no_deployment_token(deployment, base_url):
    assert handlers.deployment_token(base_url) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("token, shown", [(None, False), ("own", True)])
async def test_authenticate_counts_predictions_only_for_the_integrations_own_token(
    deployment, monkeypatch, token, shown
):
    api = AsyncMock()
    api.__aenter__.return_value = api
    api.verify_token.return_value = 7
    monkeypatch.setattr(handlers, "client_for", lambda *args, **kwargs: api)
    result = await handlers.action_auth(integration_at(), AuthenticateConfig(api_token=token))
    assert result["valid_credentials"] is True
    assert ("predictions_visible" in result) is shown


@pytest.mark.asyncio
async def test_an_event_dated_to_the_year_says_so(config, api, store, cdn):
    older = detection(start="2022-01-01")
    older.properties["change_date_precision"] = "year"
    cdn.detections[RUN] = [older, detection("b", x=10.7)]
    monitor = make_monitor(config, api, store)
    await monitor.collect()
    precisions = sorted(e["event_details"]["change_date_precision"] for e in monitor.sender.send.call_args.args[0])
    assert precisions == ["month", "year"]
