"""Choosing the EarthRanger event type, and creating the default one at the destination."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from app.actions import earthranger, event_type, handlers
from app.actions.change_events import FORM_END_TIME, FORM_FIELDS, FORM_START_TIME
from app.actions.configurations import CreateEventTypeConfig, PullEventsConfig
from app.actions.core import ExecutableActionMixin, GenericActionConfiguration
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
)
from gundi_client_v2.errors import GundiAPIError

SITE = "https://er.example.test"
CATEGORIES = [
    {"value": "monitoring", "display": "Monitoring"},
    {"value": "security", "display": "Security"},
]


def destination(name="Reserve", type_="earth_ranger", auth=None, base_url=SITE + "/"):
    """A connection's destination and the integration details Gundi holds for it."""
    summary = SimpleNamespace(id=name, type=SimpleNamespace(value=type_))
    data = {"authentication_type": "token", "token": "er-token"} if auth is None else auth
    configurations = [
        SimpleNamespace(action=SimpleNamespace(value="auth"), data=data),
        SimpleNamespace(action=SimpleNamespace(value="push_events"), data={}),
    ]
    details = SimpleNamespace(name=name, base_url=base_url, configurations=configurations)
    return summary, details


@pytest.fixture
def gundi(mocker):
    """Stands in for the Gundi API: set ``destinations`` to (summary, details) pairs."""
    api = AsyncMock()
    api.__aenter__.return_value = api
    api.destinations = [destination()]

    async def connection(integration_id):
        return SimpleNamespace(destinations=[summary for summary, _ in api.destinations])

    async def details(integration_id):
        return next(d for summary, d in api.destinations if summary.id == integration_id)

    api.get_connection_details.side_effect = connection
    api.get_integration_details.side_effect = details
    mocker.patch.object(event_type, "GundiClient", return_value=api)
    return api


@pytest.fixture
def site(monkeypatch):
    """Stands in for EarthRanger: records requests and answers from ``state``."""
    state = SimpleNamespace(requests=[], types={}, categories=CATEGORIES, create_status=201)

    def route(request: httpx.Request) -> httpx.Response:
        state.requests.append(request)
        path = request.url.path
        if path == "/oauth2/token":
            return httpx.Response(200, json={"access_token": "from-login"})
        if path == "/api/v1.0/activity/events/categories":
            return httpx.Response(200, json={"data": state.categories})
        if request.method == "POST" and path == "/api/v2.0/activity/eventtypes/":
            if state.create_status >= 400:
                return httpx.Response(state.create_status, json={"detail": "refused"})
            body = json.loads(request.content)
            state.types[body["value"]] = body
            return httpx.Response(201, json={"data": body})
        value = path.rsplit("/", 1)[-1]
        if value in state.types:
            return httpx.Response(200, json={"data": state.types[value]})
        return httpx.Response(404, json={"status": {"code": 404}})

    monkeypatch.setattr(
        earthranger,
        "_client",
        lambda **kwargs: httpx.AsyncClient(transport=httpx.MockTransport(route), **kwargs),
    )
    return state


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
    payload = event_type.event_type_payload("monitoring")
    assert payload["value"] == PullEventsConfig.__fields__["event_type"].default
    assert payload["category"] == "monitoring"
    # Detections are polygons.
    assert payload["geometry_type"] == "Polygon"
    form = json.loads(payload["schema"])  # the v2 API takes the form as a string
    fields = set(form["json"]["properties"])
    assert {*FORM_FIELDS, FORM_START_TIME, FORM_END_TIME} <= fields
    assert {"site_id", "first_discovered_at", "change_date_precision"} <= fields
    # Every field has a place in the form's layout.
    assert fields == set(form["ui"]["fields"])


@pytest.mark.asyncio
async def test_missing_event_type_is_created_in_the_chosen_category(gundi, site):
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    assert result == {
        "event_type": "olmoearth_detection",
        "destinations": [
            {
                "destination": "Reserve",
                "url": SITE + "/",
                "event_type": "olmoearth_detection",
                "status": "created",
                "category": "monitoring",
            }
        ],
    }
    created = site.types["olmoearth_detection"]
    assert (created["category"], created["geometry_type"]) == ("monitoring", "Polygon")
    assert all(r.headers["authorization"] == "Bearer er-token" for r in site.requests)
    # The saved token never comes back in the result.
    assert "er-token" not in json.dumps(result)


@pytest.mark.asyncio
async def test_existing_event_type_is_left_alone(gundi, site):
    site.types["olmoearth_detection"] = {
        "value": "olmoearth_detection", "category": "security", "geometry_type": "Polygon",
    }
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    (outcome,) = result["destinations"]
    assert (outcome["status"], outcome["category"]) == ("already_exists", "security")
    assert "warning" not in outcome
    assert [r.method for r in site.requests] == ["GET"]


@pytest.mark.asyncio
async def test_existing_point_event_type_is_flagged(gundi, site):
    site.types["olmoearth_detection"] = {
        "value": "olmoearth_detection", "category": "security", "geometry_type": "Point",
    }
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    assert "Polygon" in result["destinations"][0]["warning"]


@pytest.mark.asyncio
async def test_unknown_category_is_refused_before_anything_is_created(gundi, site):
    with pytest.raises(IntegrationConfigurationError, match="monitoring, security"):
        await event_type.create_default_event_type("integration-1", "wildlife")
    assert not any(r.method == "POST" for r in site.requests)


@pytest.mark.asyncio
async def test_only_earthranger_destinations_are_touched(gundi, site):
    gundi.destinations = [destination("Elsewhere", type_="smart_connect"), destination("Reserve")]
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    assert [d["destination"] for d in result["destinations"]] == ["Reserve"]


@pytest.mark.asyncio
@pytest.mark.parametrize("unconnected", ["no connection", "no EarthRanger destination"])
async def test_integration_without_an_earthranger_destination_is_told_to_connect(
    gundi, site, unconnected
):
    if unconnected == "no connection":
        gundi.get_connection_details.side_effect = GundiAPIError(404, "not found")
    else:
        gundi.destinations = [destination("Elsewhere", type_="smart_connect")]
    with pytest.raises(IntegrationConfigurationError, match="no EarthRanger destination"):
        await event_type.create_default_event_type("integration-1", "monitoring")
    assert site.requests == []


@pytest.mark.asyncio
async def test_username_and_password_destination_logs_in_first(gundi, site):
    gundi.destinations = [
        destination(
            auth={"authentication_type": "username_password", "username": "u", "password": "p"}
        )
    ]
    result = await event_type.create_default_event_type("integration-1", "monitoring")
    assert result["destinations"][0]["status"] == "created"
    login, *calls = site.requests
    assert login.url.path == "/oauth2/token" and b"grant_type=password" in login.content
    assert all(r.headers["authorization"] == "Bearer from-login" for r in calls)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "auth",
    [
        {"authentication_type": "token", "token": ""},
        {"authentication_type": "username_password", "username": "u", "password": ""},
    ],
)
async def test_destination_without_credentials_is_a_configuration_problem(gundi, site, auth):
    gundi.destinations = [destination(auth=auth)]
    with pytest.raises(IntegrationConfigurationError, match="Reserve"):
        await event_type.create_default_event_type("integration-1", "monitoring")
    assert site.requests == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status, error",
    [(401, IntegrationAuthError), (403, IntegrationAuthError), (400, IntegrationBadResponseError)],
)
async def test_refusal_from_earthranger_names_the_destination(gundi, site, status, error):
    site.create_status = status
    with pytest.raises(error, match="Reserve") as raised:
        await event_type.create_default_event_type("integration-1", "monitoring")
    assert raised.value.status_code == status
    assert "er-token" not in str(raised.value)


@pytest.mark.asyncio
async def test_unreachable_earthranger_is_a_connection_error(gundi, monkeypatch):
    def refuse(request):
        raise httpx.ConnectError("no route to host")

    monkeypatch.setattr(
        earthranger,
        "_client",
        lambda **kwargs: httpx.AsyncClient(transport=httpx.MockTransport(refuse), **kwargs),
    )
    with pytest.raises(IntegrationConnectionError, match="Reserve"):
        await event_type.create_default_event_type("integration-1", "monitoring")
