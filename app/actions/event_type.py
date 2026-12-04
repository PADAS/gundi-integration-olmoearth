"""Create the default EarthRanger event type at an integration's destinations.

The EarthRanger integration does the creating, in its Create Event Type action.
This connector asks Gundi to run that action at each connected EarthRanger site,
so it never sees the site's credentials.
"""

import json
from pathlib import Path

import httpx

from app.services.errors import IntegrationConfigurationError, IntegrationError
from app.services.gundi import GundiClient
from gundi_client_v2.errors import GundiAPIError

# Gundi's integration type for EarthRanger sites, and its action that adds an event type.
EARTHRANGER_TYPE = "earth_ranger"
CREATE_ACTION = "create_event_type"
# Gundi answers only once the EarthRanger integration has finished, which takes
# several calls to the site; the client's default of 20 seconds is too short.
ACTION_TIMEOUT_SECONDS = 120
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


def _owner_id(integration):
    owner = getattr(integration, "owner", None)
    return str(owner.id) if owner is not None and getattr(owner, "id", None) else None


async def _earthranger_destinations(gundi: GundiClient, integration_id: str) -> tuple[list, list]:
    """The EarthRanger sites the integration feeds, as Gundi describes them: those
    of the integration's own organization, and those of other organizations.

    Gundi runs the action on this connector's word, without asking whether the
    person who started it may manage the destination. Someone who manages this
    integration manages its organization's integrations, so only those are changed.
    """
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
    owner = _owner_id(connection.provider)
    own = [site for site in sites if owner and _owner_id(site) == owner]
    others = [site for site in sites if site not in own]
    if not own:
        raise IntegrationConfigurationError(
            "The EarthRanger destinations of this integration belong to another organization. "
            "Run Create Event Type from the EarthRanger integration there."
        )
    return own, others


async def _require_create_action(gundi: GundiClient, sites: list) -> None:
    """Refuse before anything runs if an EarthRanger integration lacks the action."""
    outdated = []
    for site in sites:
        details = await gundi.get_integration_details(site.id)
        if CREATE_ACTION not in {action.value for action in details.type.actions or []}:
            outdated.append(site.name)
    if outdated:
        raise IntegrationConfigurationError(
            f"The EarthRanger integration {', '.join(outdated)} has no Create Event Type action. "
            "The EarthRanger integration type needs to be updated in this Gundi environment."
        )


async def _create_at(gundi: GundiClient, destination, settings: dict) -> dict:
    name = destination.name
    try:
        outcome = await _run_action(gundi, str(destination.id), CREATE_ACTION, settings)
    except GundiAPIError as exc:
        status = exc.status_code
        if status == 500:
            # How Gundi passes on that the action failed; it does not say why. The
            # EarthRanger integration records the reason in its own activity log.
            reason = (
                f"The EarthRanger integration {name} could not create the event type "
                "(HTTP 500 from Gundi). Its activity log has the reason; an unknown "
                "event category and missing permissions are the usual ones."
            )
        elif status in (401, 403, 404):
            reason = (
                f"Gundi did not let this connector run Create Event Type at {name} "
                f"(HTTP {status}). Nothing ran there."
            )
        else:
            reason = (
                f"Gundi could not run Create Event Type at {name} (HTTP {status}). "
                "Run the action again."
            )
        raise EventTypeSetupError(reason) from exc
    except httpx.TransportError as exc:
        # The request may have reached the EarthRanger integration all the same.
        waited = "did not answer in time" if isinstance(exc, httpx.TimeoutException) else "could not be reached"
        raise EventTypeSetupError(
            f"Gundi {waited} while Create Event Type ran at {name}, so the event type "
            "may or may not have been created. Run the action again to find out."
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


def _summary(result: dict) -> str:
    status = result["status"].replace("_", " ")
    return f"{result['destination']}: {status}" + (f" ({result['error']})" if "error" in result else "")


async def create_default_event_type(integration_id: str, category: str) -> dict:
    """Create the default event type at every EarthRanger destination that lacks it.

    Every destination is tried, so one failure does not hide what happened at the
    others; the error then says how each one went.
    """
    settings = event_type_settings(category)
    async with GundiClient(data_timeout=ACTION_TIMEOUT_SECONDS) as gundi:
        sites, others = await _earthranger_destinations(gundi, integration_id)
        await _require_create_action(gundi, sites)
        results, first_failure = [], None
        for site in sites:
            try:
                results.append(await _create_at(gundi, site, settings))
            except EventTypeSetupError as exc:
                first_failure = first_failure or exc
                results.append({
                    "destination": site.name, "event_type": settings["value"],
                    "status": "failed", "error": exc.message,
                })
    results += [
        {
            "destination": site.name, "event_type": settings["value"], "status": "skipped",
            "reason": "Belongs to another organization. Run Create Event Type from the EarthRanger integration there.",
        }
        for site in others
    ]
    if first_failure is not None:
        if len(results) == 1:
            raise first_failure
        raise EventTypeSetupError(
            "The event type was not created at every EarthRanger destination. "
            + " ".join(f"{_summary(result)}." for result in results)
        ) from first_failure
    return {"event_type": settings["value"], "destinations": results}
