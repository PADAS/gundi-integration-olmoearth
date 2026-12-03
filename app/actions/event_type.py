"""Create the default EarthRanger event type at an integration's destinations.

The EarthRanger integration does the creating, in its Create Event Type action.
This connector asks Gundi to run that action at each connected EarthRanger site,
so it never sees the site's credentials.
"""

import json
from pathlib import Path

from app.services.errors import IntegrationConfigurationError, IntegrationError
from app.services.gundi import GundiClient
from gundi_client_v2.errors import GundiAPIError

# Gundi's integration type for EarthRanger sites, and its action that adds an event type.
EARTHRANGER_TYPE = "earth_ranger"
CREATE_ACTION = "create_event_type"
# The event type the monitor sends by default, with the form its events fill, laid
# out as the settings of the EarthRanger action.
DEFAULT_EVENT_TYPE = json.loads(
    (Path(__file__).parent / "default_event_type.json").read_text()
)


class EventTypeSetupError(IntegrationError):
    """An EarthRanger destination did not create the event type.

    Not a bad response: that category names the provider (OlmoEarth) in the
    activity log, and the failure is on the destination's side.
    """

    default_title = "EarthRanger did not create the event type"


def event_type_settings(category: str) -> dict:
    """The default event type as the EarthRanger action's settings, in ``category``."""
    return {
        **DEFAULT_EVENT_TYPE,
        "category": category,
        # Sent as text, which is how the action's form declares it.
        "form_schema": json.dumps(DEFAULT_EVENT_TYPE["form_schema"]),
    }


async def _run_action(gundi: GundiClient, integration_id: str, action: str, settings: dict) -> dict:
    """Have Gundi run ``action`` at another integration and return its result.

    gundi-client-v2 has no method for the execute endpoint yet, so this goes
    through the client's request helper, which adds the runner's credentials.
    """
    response = await gundi._post(
        f"{gundi.integrations_endpoint}/{integration_id}/actions/{action}/execute/",
        data={"run_in_background": False, "config_overrides": settings},
    )
    gundi._raise_for_status(response)
    return response.json()


async def _earthranger_destinations(gundi: GundiClient, integration_id: str) -> list:
    """The EarthRanger sites the integration feeds, as Gundi describes them."""
    try:
        connection = await gundi.get_connection_details(integration_id)
    except GundiAPIError as exc:
        if exc.status_code != 404:
            raise
        connection = None
    sites = [
        destination
        for destination in (connection and connection.destinations) or []
        if getattr(destination.type, "value", None) == EARTHRANGER_TYPE
    ]
    if not sites:
        raise IntegrationConfigurationError(
            "This integration has no EarthRanger destination. Connect it to one first."
        )
    return sites


async def _create_at(gundi: GundiClient, destination, settings: dict) -> dict:
    name = destination.name
    details = await gundi.get_integration_details(destination.id)
    if CREATE_ACTION not in {action.value for action in details.type.actions or []}:
        raise IntegrationConfigurationError(
            f"The EarthRanger integration {name} has no Create Event Type action. "
            "The EarthRanger integration type needs to be updated in this Gundi environment."
        )
    try:
        outcome = await _run_action(gundi, str(destination.id), CREATE_ACTION, settings)
    except GundiAPIError as exc:
        # Gundi passes on that the action failed, not why. The EarthRanger
        # integration records the reason in its own activity log.
        raise EventTypeSetupError(
            f"The EarthRanger integration {name} could not create the event type "
            f"(HTTP {exc.status_code} from Gundi). Its activity log has the reason; an "
            "unknown event category and missing permissions are the usual ones."
        ) from exc
    if not isinstance(outcome, dict) or outcome.get("status") not in ("created", "already_exists"):
        raise EventTypeSetupError(
            f"The EarthRanger integration {name} gave no clear answer about the event type."
        )
    result = {
        "destination": name,
        "event_type": settings["value"],
        "status": outcome["status"],
        "category": outcome.get("category"),
    }
    if outcome["status"] == "already_exists" and outcome.get("geometry_type") != settings["geometry_type"]:
        # Detections are polygons; a point event type cannot show them.
        result["warning"] = (
            f"The existing event type takes {outcome.get('geometry_type') or 'point'} "
            f"geometry; detections need {settings['geometry_type']}."
        )
    return result


async def create_default_event_type(integration_id: str, category: str) -> dict:
    """Create the default event type at every EarthRanger destination that lacks it."""
    settings = event_type_settings(category)
    async with GundiClient() as gundi:
        results = [
            await _create_at(gundi, destination, settings)
            for destination in await _earthranger_destinations(gundi, integration_id)
        ]
    return {"event_type": settings["value"], "destinations": results}
