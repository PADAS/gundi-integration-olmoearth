"""Create the default EarthRanger event type at an integration's destinations."""

import json
from pathlib import Path

from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
)
from app.services.gundi import GundiClient
from app.services.utils import find_config_for_action
from gundi_client_v2.errors import GundiAPIError

from . import earthranger

# Gundi's integration type for EarthRanger sites.
EARTHRANGER_TYPE = "earth_ranger"
# The event type the monitor sends by default, with the form its events fill.
DEFAULT_EVENT_TYPE = json.loads(
    (Path(__file__).parent / "default_event_type.json").read_text()
)


def event_type_payload(category: str) -> dict:
    """The default event type as EarthRanger's v2 API takes it, in ``category``."""
    return {
        **DEFAULT_EVENT_TYPE,
        "category": category,
        # The v2 API takes the form as a JSON document in a string.
        "schema": json.dumps(DEFAULT_EVENT_TYPE["schema"], indent=2),
    }


async def _token(name: str, base_url: str, auth: dict) -> str:
    if auth.get("authentication_type") == "username_password":
        if not auth.get("username") or not auth.get("password"):
            raise IntegrationConfigurationError(
                f"The EarthRanger destination {name} has no username and password saved."
            )
        return await earthranger.login(base_url, auth["username"], auth["password"])
    if not auth.get("token"):
        raise IntegrationConfigurationError(
            f"The EarthRanger destination {name} has no token saved."
        )
    return auth["token"]


async def earthranger_destinations(integration_id: str) -> list[dict]:
    """Name, URL and saved authentication of each EarthRanger site the integration feeds."""
    async with GundiClient() as gundi:
        try:
            connection = await gundi.get_connection_details(integration_id)
        except GundiAPIError as exc:
            if exc.status_code != 404:
                raise
            connection = None
        found = []
        for destination in (connection and connection.destinations) or []:
            if getattr(destination.type, "value", None) != EARTHRANGER_TYPE:
                continue
            details = await gundi.get_integration_details(destination.id)
            auth = find_config_for_action(details.configurations, "auth")
            if not details.base_url or not auth:
                raise IntegrationConfigurationError(
                    f"The EarthRanger destination {details.name} has no site URL or "
                    "authentication saved."
                )
            found.append(
                {"name": details.name, "base_url": details.base_url, "auth": auth.data}
            )
    if not found:
        raise IntegrationConfigurationError(
            "This integration has no EarthRanger destination. Connect it to one first."
        )
    return found


async def _create_at(destination: dict, category: str) -> dict:
    name, base_url = destination["name"], destination["base_url"]
    wanted = event_type_payload(category)
    result = {"destination": name, "url": base_url, "event_type": wanted["value"]}
    token = await _token(name, base_url, destination["auth"])
    async with earthranger.EarthRangerSite(base_url, token) as site:
        existing = await site.event_type(wanted["value"])
        if existing is not None:
            result.update(status="already_exists", category=existing.get("category"))
            if existing.get("geometry_type") != wanted["geometry_type"]:
                # Detections are polygons; a point event type cannot show them.
                result["warning"] = (
                    f"The existing event type takes {existing.get('geometry_type')} "
                    f"geometry; detections need {wanted['geometry_type']}."
                )
            return result
        categories = {c.get("value"): c.get("display") for c in await site.event_categories()}
        if category not in categories:
            raise IntegrationConfigurationError(
                f"{name} has no event category '{category}'. Its categories are: "
                f"{', '.join(sorted(str(value) for value in categories))}."
            )
        await site.create_event_type(wanted)
    result.update(status="created", category=category)
    return result


async def create_default_event_type(integration_id: str, category: str) -> dict:
    """Create the default event type at every EarthRanger destination that lacks it."""
    results = []
    for destination in await earthranger_destinations(integration_id):
        name = destination["name"]
        try:
            results.append(await _create_at(destination, category))
        except earthranger.EarthRangerUnreachable as exc:
            raise IntegrationConnectionError(
                f"Could not reach the EarthRanger destination {name}: {exc}"
            ) from exc
        except earthranger.EarthRangerError as exc:
            if exc.status_code in (401, 403):
                raise IntegrationAuthError(
                    f"The EarthRanger destination {name} refused its saved credentials, or "
                    f"they may not manage event types (HTTP {exc.status_code}).",
                    status_code=exc.status_code,
                ) from exc
            raise IntegrationBadResponseError(
                f"The EarthRanger destination {name} did not accept the event type: {exc}",
                status_code=exc.status_code,
            ) from exc
    return {"event_type": DEFAULT_EVENT_TYPE["value"], "destinations": results}
