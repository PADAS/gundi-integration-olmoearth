"""Choosing the EarthRanger event type, and creating the default one at the destination."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from app.actions import event_type, handlers
from app.olmoearth.change_events import (
    FORM_END_TIME,
    FORM_FIELDS,
    FORM_START_TIME,
    VIEWER_LINK_FIELD,
)
from app.actions.configurations import CreateEventTypeConfig, PullEventsConfig
from app.actions.core import ExecutableActionMixin, GenericActionConfiguration
from app.services.errors import IntegrationConfigurationError, classify_error
from app.services.retry_policies import is_retryable_failure
from gundi_client_v2.errors import GundiAPIError

API = "https://gundi.example.test/v2/integrations"


ORGANIZATION = "org-1"
# The settings of the EarthRanger integration's Create Event Type action, as of
# PADAS/gundi-integration-earthranger#63: every name it takes, and the ones it
# requires. Update with that action; a setting sent under another name is refused.
EARTHRANGER_ACTION_SETTINGS = {
    "value", "display", "category", "geometry_type", "icon", "default_priority", "form_schema",
}
EARTHRANGER_ACTION_REQUIRED = {"value", "display", "category"}


def destination(
    name="Reserve", type_="earth_ranger", actions=("auth", "create_event_type"), owner=ORGANIZATION,
):
    """A connection's destination and the integration details Gundi holds for it."""
    summary = SimpleNamespace(
        id=f"id-{name}", name=name, type=SimpleNamespace(value=type_),
        owner=SimpleNamespace(id=owner) if owner else None,
    )
    details = SimpleNamespace(
        name=name,
        type=SimpleNamespace(actions=[SimpleNamespace(value=value) for value in actions]),
    )
    return summary, details


@pytest.fixture
def gundi(mocker):
    """Stands in for the Gundi API. ``destinations`` holds (summary, details) pairs;
    ``answers`` maps a destination id to the execute endpoint's response."""
    api = AsyncMock()
    api.__aenter__.return_value = api
    api.integrations_endpoint = API
    api.destinations = [destination()]
    api.answers = {}
    api.executed = []

    async def connection(integration_id):
        return SimpleNamespace(
            provider=SimpleNamespace(owner=SimpleNamespace(id=ORGANIZATION)),
            destinations=[summary for summary, _ in api.destinations],
        )

    async def details(integration_id):
        return next(d for summary, d in api.destinations if summary.id == integration_id)

    async def post(url, data=None):
        api.executed.append((url, data))
        integration_id = url.split("/")[-5]
        category = data["config_overrides"]["category"]
        answer = api.answers.get(
            integration_id,
            httpx.Response(200, json={
                "status": "created", "event_type": "olmoearth_detection",
                "category": category, "geometry_type": "Polygon",
            }),
        )
        if isinstance(answer, Exception):
            raise answer
        return answer

    def raise_for_status(response):
        if response.is_error:
            raise GundiAPIError(response.status_code, response.text)

    api.get_connection_details.side_effect = connection
    api.get_integration_details.side_effect = details
    api._post.side_effect = post
    api._raise_for_status = raise_for_status
    api.client = mocker.patch.object(event_type, "GundiClient", return_value=api)
    return api


def test_event_type_is_picked_from_the_destination_and_can_still_be_typed():
    reference = PullEventsConfig.ui_schema()["event_type"]["gundi:reference"]
    assert reference == {
        "action": "list_event_types",
        "target": "destination",
        "params": {},
        "allow_free_text": True,
    }
    assert PullEventsConfig.schema()["properties"]["event_type"]["default"] == "olmoearth_detection"


def test_create_action_is_a_button_with_a_category_from_the_destination():
    assert issubclass(CreateEventTypeConfig, (GenericActionConfiguration, ExecutableActionMixin))
    assert CreateEventTypeConfig.schema()["required"] == ["category"]
    reference = CreateEventTypeConfig.ui_schema()["category"]["gundi:reference"]
    assert (reference["action"], reference["target"]) == ("list_event_categories", "destination")
    assert handlers.action_create_event_type.action_title == "Create EarthRanger Event Type"


def test_default_event_type_is_the_one_the_monitor_sends_and_shows_its_fields():
    settings = event_type.event_type_settings("monitoring")
    assert settings["value"] == PullEventsConfig.__fields__["event_type"].default
    assert settings["category"] == "monitoring"
    # Detections are polygons.
    assert settings["geometry_type"] == "Polygon"
    form = json.loads(settings["form_schema"])  # text, as the EarthRanger action declares it
    fields = set(form["json"]["properties"])
    assert {*FORM_FIELDS, FORM_START_TIME, FORM_END_TIME, VIEWER_LINK_FIELD} <= fields
    assert {"site_id", "first_discovered_at", "change_date_precision"} <= fields
    # Every field has a place in the form's layout.
    assert fields == set(form["ui"]["fields"])


@pytest.mark.asyncio
async def test_event_type_is_created_by_the_earthranger_integration(gundi):
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    assert result == {
        "event_type": "olmoearth_detection",
        "destinations": [
            {
                "destination": "Reserve",
                "event_type": "olmoearth_detection",
                "status": "created",
                "category": "monitoring",
            }
        ],
    }
    ((url, body),) = gundi.executed
    assert url == f"{API}/id-Reserve/actions/create_event_type/execute/"
    assert body["run_in_background"] is False
    assert body["config_overrides"] == event_type.event_type_settings("monitoring")
    # Only the EarthRanger integration talks to EarthRanger: nothing here asks
    # Gundi for the destination's credentials.
    gundi.get_integration_api_key.assert_not_called()
    # Gundi answers once the EarthRanger integration is done, so the wait is long.
    assert gundi.client.call_args.kwargs["data_timeout"] >= 60


def test_settings_sent_are_ones_the_earthranger_action_takes():
    settings = event_type.event_type_settings("monitoring")
    assert EARTHRANGER_ACTION_REQUIRED <= set(settings) <= EARTHRANGER_ACTION_SETTINGS
    assert settings["geometry_type"] in ("Point", "Polygon")
    assert settings["default_priority"] in (0, 100, 200, 300)
    # The form goes as JSON text holding EarthRanger's schema and layout.
    assert {"json", "ui"} <= set(json.loads(settings["form_schema"]))


@pytest.mark.asyncio
async def test_action_creates_the_event_type_in_the_chosen_category(gundi, mocker, mock_publish_event):
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    result = await handlers.action_create_event_type(
        SimpleNamespace(id="integration-1"), CreateEventTypeConfig(category="monitoring")
    )
    assert result["destinations"][0]["status"] == "created"
    gundi.get_connection_details.assert_awaited_once_with("integration-1")
    assert gundi.executed[0][1]["config_overrides"]["category"] == "monitoring"


@pytest.mark.asyncio
async def test_existing_event_type_is_reported_as_found(gundi):
    gundi.answers["id-Reserve"] = httpx.Response(200, json={
        "status": "already_exists", "event_type": "olmoearth_detection",
        "category": "security", "geometry_type": "Polygon",
    })
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    (outcome,) = result["destinations"]
    assert (outcome["status"], outcome["category"]) == ("already_exists", "security")
    assert "warning" not in outcome


@pytest.mark.asyncio
@pytest.mark.parametrize("geometry", ["Point", None])
async def test_existing_event_type_that_cannot_show_polygons_is_flagged(gundi, geometry):
    gundi.answers["id-Reserve"] = httpx.Response(200, json={
        "status": "already_exists", "event_type": "olmoearth_detection",
        "category": "security", "geometry_type": geometry,
    })
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    assert "Polygon" in result["destinations"][0]["warning"]


@pytest.mark.asyncio
async def test_only_earthranger_destinations_are_asked(gundi):
    gundi.destinations = [
        destination("Elsewhere", type_="smart_connect"), destination("Reserve"), destination("Park"),
    ]
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    assert [d["destination"] for d in result["destinations"]] == ["Reserve", "Park"]
    assert len(gundi.executed) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("unconnected", ["no connection", "no EarthRanger destination"])
async def test_integration_without_an_earthranger_destination_is_told_to_connect(gundi, unconnected):
    if unconnected == "no connection":
        gundi.get_connection_details.side_effect = GundiAPIError(404, "not found")
    else:
        gundi.destinations = [destination("Elsewhere", type_="smart_connect")]
    with pytest.raises(IntegrationConfigurationError, match="no EarthRanger destination"):
        await event_type.create_default_event_type("integration-1", "monitoring")
    assert gundi.executed == []


@pytest.mark.asyncio
async def test_earthranger_integration_without_the_action_is_named_before_anything_runs(gundi):
    """An EarthRanger integration type registered before the action existed."""
    gundi.destinations = [destination(actions=("auth", "pull_events"))]
    with pytest.raises(IntegrationConfigurationError, match="Reserve.*needs to be updated"):
        await event_type.create_default_event_type("integration-1", "monitoring")
    assert gundi.executed == []


@pytest.mark.asyncio
async def test_one_outdated_earthranger_integration_stops_all_destinations(gundi):
    gundi.destinations = [destination("Reserve"), destination("Park", actions=("auth",))]
    with pytest.raises(IntegrationConfigurationError, match="Park.*needs to be updated"):
        await event_type.create_default_event_type("integration-1", "monitoring")
    assert gundi.executed == []


@pytest.mark.asyncio
async def test_failure_at_one_destination_still_tries_the_others_and_names_each(gundi):
    gundi.destinations = [destination("Reserve"), destination("Park"), destination("Coast")]
    gundi.answers["id-Park"] = httpx.Response(500, text="Internal Server Error")
    with pytest.raises(event_type.EventTypeSetupError) as raised:
        await event_type.create_default_event_type("integration-1", "monitoring")
    message = raised.value.message
    assert "Reserve: created." in message and "Coast: created." in message
    assert "Park: failed" in message and "activity log" in message
    assert len(gundi.executed) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403, 404])
async def test_refusal_by_gundi_is_not_blamed_on_the_earthranger_integration(gundi, status):
    gundi.answers["id-Reserve"] = httpx.Response(status, text="no")
    with pytest.raises(event_type.EventTypeSetupError, match="Nothing ran there") as raised:
        await event_type.create_default_event_type("integration-1", "monitoring")
    assert "activity log" not in raised.value.message


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [429, 502, 503])
async def test_trouble_at_gundi_asks_for_another_run(gundi, status):
    gundi.answers["id-Reserve"] = httpx.Response(status, text="later")
    with pytest.raises(event_type.EventTypeSetupError, match=f"HTTP {status}.*again") as raised:
        await event_type.create_default_event_type("integration-1", "monitoring")
    assert "activity log" not in raised.value.message


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure, said",
    [(httpx.ReadTimeout("slow"), "did not answer in time"), (httpx.ConnectError("down"), "could not be reached")],
)
async def test_lost_answer_leaves_the_outcome_open(gundi, failure, said):
    gundi.answers["id-Reserve"] = failure
    with pytest.raises(event_type.EventTypeSetupError, match=f"{said}.*may or may not") as raised:
        await event_type.create_default_event_type("integration-1", "monitoring")
    # Not reported as OlmoEarth being unreachable.
    assert classify_error(raised.value).error_type != "connectivity"


@pytest.mark.asyncio
async def test_destination_of_another_organization_is_skipped(gundi):
    gundi.destinations = [destination("Reserve"), destination("Partner", owner="org-2"), destination("Unowned", owner=None)]
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    assert [(d["destination"], d["status"]) for d in result["destinations"]] == [
        ("Reserve", "created"), ("Partner", "skipped"), ("Unowned", "skipped"),
    ]
    partner, unowned = result["destinations"][1:]
    assert "another organization" in partner["reason"]
    assert "did not say which organization" in unowned["reason"]
    assert [url for url, _ in gundi.executed] == [f"{API}/id-Reserve/actions/create_event_type/execute/"]


@pytest.mark.asyncio
async def test_only_destinations_of_other_organizations_runs_nothing(gundi):
    gundi.destinations = [destination("Partner", owner="org-2")]
    with pytest.raises(IntegrationConfigurationError, match="another organization"):
        await event_type.create_default_event_type("integration-1", "monitoring")
    assert gundi.executed == []
    gundi.get_integration_details.assert_not_called()


@pytest.mark.asyncio
async def test_failure_at_the_destination_points_at_its_activity_log(gundi):
    """Gundi says the action failed but not why; the reason is logged over there."""
    gundi.answers["id-Reserve"] = httpx.Response(500, text="Internal Server Error")
    with pytest.raises(event_type.EventTypeSetupError, match="Reserve.*activity log") as raised:
        await event_type.create_default_event_type("integration-1", "monitoring")
    # Not blamed on OlmoEarth, and not something a rerun would fix by itself.
    assert classify_error(raised.value).error_type != "bad_response"
    assert is_retryable_failure(raised.value) is False


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [{"status": "started"}, {"detail": "queued"}, ["created"]])
async def test_unclear_answer_is_not_reported_as_created(gundi, answer):
    gundi.answers["id-Reserve"] = httpx.Response(200, json=answer)
    with pytest.raises(event_type.EventTypeSetupError, match="no clear answer"):
        await event_type.create_default_event_type("integration-1", "monitoring")


@pytest.mark.asyncio
async def test_integration_whose_owner_gundi_leaves_out_is_not_called_another_organization(gundi):
    async def connection(integration_id):
        return SimpleNamespace(
            provider=SimpleNamespace(owner=None),
            destinations=[summary for summary, _ in gundi.destinations],
        )

    gundi.get_connection_details.side_effect = connection
    with pytest.raises(event_type.EventTypeSetupError, match="did not say which organization") as raised:
        await event_type.create_default_event_type("integration-1", "monitoring")
    assert "another organization" not in raised.value.message
    assert gundi.executed == []


@pytest.mark.asyncio
async def test_destinations_without_an_owner_are_not_called_another_organization(gundi):
    gundi.destinations = [destination("Unowned", owner=None)]
    with pytest.raises(event_type.EventTypeSetupError, match="did not say which organization"):
        await event_type.create_default_event_type("integration-1", "monitoring")
    assert gundi.executed == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure, said", [(GundiAPIError(403, "no"), "HTTP 403"), (httpx.ReadTimeout("slow"), "ReadTimeout")],
)
async def test_destination_gundi_cannot_describe_is_named_and_nothing_runs(gundi, failure, said):
    gundi.destinations = [destination("Reserve"), destination("Park")]
    described = gundi.get_integration_details.side_effect

    async def details(integration_id):
        if integration_id == "id-Park":
            raise failure
        return await described(integration_id)

    gundi.get_integration_details.side_effect = details
    with pytest.raises(event_type.EventTypeSetupError, match=f"Park.*{said}.*Nothing ran"):
        await event_type.create_default_event_type("integration-1", "monitoring")
    assert gundi.executed == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer, said",
    [
        (httpx.Response(200, text="<html>Sign in</html>"), "no clear answer"),
        (RuntimeError("token refresh failed"), "RuntimeError.*may or may not"),
    ],
)
async def test_unexpected_failure_at_one_destination_still_reports_the_others(gundi, answer, said):
    gundi.destinations = [destination("Reserve"), destination("Park"), destination("Coast")]
    gundi.answers["id-Park"] = answer
    with pytest.raises(event_type.EventTypeSetupError, match=f"Park: failed.*{said}") as raised:
        await event_type.create_default_event_type("integration-1", "monitoring")
    message = raised.value.message
    assert "Reserve: created." in message and "Coast: created." in message
    assert "token refresh failed" not in message
    assert len(gundi.executed) == 3


@pytest.mark.asyncio
async def test_destinations_are_asked_at_the_same_time(gundi):
    """Waiting for each in turn could outlast the time the runner gives an action."""
    import asyncio

    gundi.destinations = [destination(name) for name in ("Reserve", "Park", "Coast")]
    waiting, all_started = [], asyncio.Event()
    answer = gundi._post.side_effect

    async def post(url, data=None):
        waiting.append(url)
        if len(waiting) == 3:
            all_started.set()
        await asyncio.wait_for(all_started.wait(), timeout=1)
        return await answer(url, data)

    gundi._post.side_effect = post
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    assert [d["destination"] for d in result["destinations"]] == ["Reserve", "Park", "Coast"]


@pytest.mark.asyncio
async def test_combined_error_gives_each_reason_once_punctuated(gundi):
    gundi.destinations = [destination("Reserve"), destination("Partner", owner="org-2")]
    gundi.answers["id-Reserve"] = httpx.Response(503, text="later")
    with pytest.raises(event_type.EventTypeSetupError) as raised:
        await event_type.create_default_event_type("integration-1", "monitoring")
    message = raised.value.message
    assert ".)" not in message and ".." not in message
    assert "Partner: skipped (Belongs to another organization" in message


@pytest.mark.asyncio
@pytest.mark.parametrize("geometry, warned", [("Polygon", ["inactive"]), ("Point", ["Polygon", "inactive"])])
async def test_existing_event_type_that_is_inactive_is_flagged(gundi, geometry, warned):
    gundi.answers["id-Reserve"] = httpx.Response(200, json={
        "status": "already_exists", "event_type": "olmoearth_detection",
        "category": "security", "geometry_type": geometry, "is_active": False,
    })
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    assert all(word in result["destinations"][0]["warning"] for word in warned)


@pytest.mark.asyncio
@pytest.mark.parametrize("active", [True, None])
async def test_event_type_not_known_to_be_inactive_is_not_flagged(gundi, active):
    gundi.answers["id-Reserve"] = httpx.Response(200, json={
        "status": "already_exists", "event_type": "olmoearth_detection",
        "category": "security", "geometry_type": "Polygon", "is_active": active,
    })
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    assert "warning" not in result["destinations"][0]
