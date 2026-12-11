"""Gundi actions for scheduling and collecting an OlmoEarth LCC monitor.

Only tasked monitors exist so far; this module will pick a monitor by the form's
"How often" choice once global monitors arrive.
"""

import logging
from datetime import datetime, timezone
from typing import Awaitable, Callable, Optional
from urllib.parse import urlsplit

from app import settings
from app.actions.core import ReferenceDataResponse, ReferenceOption, action_title
from app.olmoearth import client
from app.olmoearth.delivery import GundiEventSender
from app.services.action_scheduler import crontab_schedule
from app.services.activity_logger import activity_logger
from app.services.errors import IntegrationConfigurationError
from app.services.state import IntegrationStateManager
from app.services.utils import find_config_for_action

from .configurations import (
    AuthenticateConfig,
    CheckPredictionStatusConfig,
    CreateEventTypeConfig,
    ListModelsConfig,
    ListProjectsConfig,
    PullEventsConfig,
    ResetMonitorConfig,
    SubmitPredictionsConfig,
)
from .event_type import create_default_event_type
from .global_monitor import GlobalMonitor
from .tasked_monitor import Monitor, reset_monitor
from .tasked_state import STATE_ACTION, JobStatus

logger = logging.getLogger(__name__)
state_manager = IntegrationStateManager()
# The runner cancels every action after MAX_ACTION_EXECUTION_TIME, so a run always
# releases the lock before it expires; the expiry only frees a lock a crash left behind.
RUN_LOCK_TTL_SECONDS = settings.MAX_ACTION_EXECUTION_TIME + 300


def get_auth_config(integration) -> AuthenticateConfig:
    config = find_config_for_action(integration.configurations, "auth")
    if not config:
        raise IntegrationConfigurationError(
            "Configure the OlmoEarth authentication action first."
        )
    return AuthenticateConfig.parse_obj(config.data)


def get_monitor_config(integration) -> PullEventsConfig:
    saved = find_config_for_action(integration.configurations, "pull_events")
    if not saved:
        raise IntegrationConfigurationError(
            "Save the Collect LCC Events monitor configuration first."
        )
    return PullEventsConfig.parse_obj(saved.data)


def _origin(url: Optional[str]) -> Optional[str]:
    """A URL's scheme, host and port, lowercased; None for one without a host."""
    try:
        parts = urlsplit((url or "").strip())
        port = f":{parts.port}" if parts.port else ""
    except ValueError:
        # A port that is not a number, or brackets that do not close.
        return None
    if not parts.scheme or not parts.hostname:
        return None
    return f"{parts.scheme.lower()}://{parts.hostname.lower()}{port}"


UNREADABLE_DEPLOYMENT_TOKEN_MESSAGE = (
    "The connector's own OlmoEarth API token could not be read. This is a problem "
    "with the deployment, not with this integration's settings."
)


class UnreadableDeploymentToken(IntegrationConfigurationError):
    """The deployment names a token file that cannot be read. Unlike having no token
    at all, it is a fault to report, not a monitor that runs without one."""


def _deployment_token() -> Optional[str]:
    """The deployment's token, or None when the deployment has none.

    A deployment mounts the token as a file (OLMOEARTH_API_TOKEN_FILE) and this reads
    it on every call rather than once at startup: the mount always holds the newest
    secret version, which is how a replaced token reaches a running service. When a
    file is named, the token in the environment is not used in its place, because
    that is the token the file was meant to replace.
    """
    if not settings.OLMOEARTH_API_TOKEN_FILE:
        return settings.OLMOEARTH_API_TOKEN or None
    try:
        with open(settings.OLMOEARTH_API_TOKEN_FILE, encoding="utf-8") as token_file:
            token = token_file.read().strip()
    except (OSError, UnicodeDecodeError) as exc:
        # Neither the path nor the error text goes into a message a portal user reads.
        logger.error("Could not read the deployment's token file: %s", type(exc).__name__)
        raise UnreadableDeploymentToken(UNREADABLE_DEPLOYMENT_TOKEN_MESSAGE)
    if not token:
        logger.error("The deployment's token file is empty.")
        raise UnreadableDeploymentToken(UNREADABLE_DEPLOYMENT_TOKEN_MESSAGE)
    return token


def deployment_token(base_url: Optional[str]) -> Optional[str]:
    """The deployment's token, if it may be sent to ``base_url``: only to an origin
    in OLMOEARTH_API_TOKEN_ORIGINS, since the integration's owner sets its base URL."""
    trusted = {_origin(url) for url in settings.OLMOEARTH_API_TOKEN_ORIGINS} - {None}
    origin = _origin(base_url)
    if origin is None or origin not in trusted:
        return None
    return _deployment_token()


def api_token(integration, auth_config=None, reads_global_map=False) -> str:
    """The OlmoEarth token for one action.

    A monthly monitor reads the public land change map and needs a token only for
    satellite thumbnails, so it uses the deployment's token (OLMOEARTH_API_TOKEN_FILE,
    or OLMOEARTH_API_TOKEN) when one is set and the integration's base URL is a
    trusted OlmoEarth origin (deployment_token). Every other action works in the
    integration's own OlmoEarth projects and uses only the token saved in its
    Authenticate action: the deployment's token is shared by every organization, so
    it must never list or submit to one organization's projects for another.

    An Authenticate run checks the token it was given; given none, it checks the
    deployment's, which is what its monthly monitor will use.

    The deployment's token is looked up only where it would be used, so a token file
    that cannot be read stops the actions that need it and no others.
    """
    testing = auth_config is not None
    base_url = getattr(integration, "base_url", None)
    if reads_global_map:
        shared = deployment_token(base_url)
        if shared:
            return shared
    saved = (auth_config or get_auth_config(integration)).api_token
    if saved is not None and saved.get_secret_value():
        return saved.get_secret_value()
    if testing:
        shared = deployment_token(base_url)
        if shared:
            return shared
    raise IntegrationConfigurationError(
        "No OlmoEarth API token is saved in this integration's Authenticate action."
    )


def client_for(integration, auth_config=None, reads_global_map=False) -> client.OlmoEarthClient:
    try:
        token = api_token(integration, auth_config, reads_global_map)
    except UnreadableDeploymentToken:
        # A token file that cannot be read is reported, never run without.
        raise
    except IntegrationConfigurationError:
        # A monthly monitor reads the public land change map without a token; only
        # its thumbnails need one, and they are skipped (Monitor._queue_thumbnails).
        if not reads_global_map:
            raise
        token = None
    return client.OlmoEarthClient(
        base_url=integration.base_url, api_token=token, allow_no_token=reads_global_map
    )


def monitor_for(integration_id: str, config: PullEventsConfig, api) -> Monitor:
    """A monthly monitor reads the global map; a weekly one submits predictions."""
    kind = GlobalMonitor if config.reads_global_map else Monitor
    return kind(
        integration_id,
        config,
        api,
        state_manager,
        GundiEventSender(integration_id),
        datetime.now(timezone.utc),
    )


@action_title("Authenticate")
async def action_auth(integration, action_config: AuthenticateConfig) -> dict:
    async with client_for(integration, action_config) as api:
        total = await api.verify_token()
    own = action_config.api_token
    if own is None or not own.get_secret_value():
        # The connector's own token was checked. What its account can see is not
        # this integration's to know.
        return {"valid_credentials": True}
    return {"valid_credentials": True, "predictions_visible": total}


def reference_options(response: client.NamedRecordResponse) -> dict:
    return ReferenceDataResponse(
        options=[
            ReferenceOption(value=record.id, label=record.name or record.id)
            for record in response.records
        ],
        truncated=response.meta.total is not None
        and response.meta.total > len(response.records),
    ).dict()


@action_title("List Projects")
async def action_list_projects(integration, action_config: ListProjectsConfig) -> dict:
    async with client_for(integration) as api:
        return reference_options(
            await api.search_projects(client.ProjectSearchRequest())
        )


@action_title("List LCC Models")
async def action_list_models(integration, action_config: ListModelsConfig) -> dict:
    # Only finished fine-tuned models can run predictions.
    request = client.ModelSearchRequest(
        project_id=client.KeywordFilter(eq=str(action_config.project_id)),
        model_type=client.KeywordFilter(eq="fine_tuned"),
        status=client.KeywordFilter(eq="completed"),
    )
    async with client_for(integration) as api:
        return reference_options(await api.search_models(request))


async def run_monitor(
    integration,
    config: PullEventsConfig,
    work: Callable[[Monitor], Awaitable[dict]],
) -> dict:
    integration_id = str(integration.id)
    # Every action rewrites the one ledger value, so runs must not overlap (a manual
    # run, or a PubSub redelivery, can start while another is in progress).
    if not await state_manager.set_if_absent(
        integration_id, STATE_ACTION, source_id="lock", ttl_seconds=RUN_LOCK_TTL_SECONDS
    ):
        return {"status": "already_running"}
    try:
        async with client_for(integration, reads_global_map=config.reads_global_map) as api:
            return await work(monitor_for(integration_id, config, api))
    finally:
        await state_manager.delete_state(integration_id, STATE_ACTION, source_id="lock")


# Both monitor actions run every 4 hours but have work only around a prediction:
# a run that found nothing to do logs nothing, so the activity log shows the runs
# that submitted, collected or failed. Their start is not logged either, so a quiet
# run leaves no entry without an end.
IDLE_SUBMIT_STATUSES = {
    "already_running",
    "not_due",
    "waiting_for_existing_prediction",
    # A monthly monitor submits nothing; OlmoEarth publishes the global map.
    "not_used_for_monthly",
}
IDLE_COLLECT_COUNTS = (
    "events_sent", "events_updated", "events_rejected", "pages_read", "thumbnails_attempted"
)


def submit_was_idle(result: dict) -> bool:
    return result.get("status") in IDLE_SUBMIT_STATUSES


def collect_was_idle(result: dict) -> bool:
    """Nothing sent, read or tried, and no prediction finished or failed: either no
    prediction is active, or OlmoEarth is still running it."""
    if result.get("status") == "already_running":
        return True
    job = result.get("job")
    return not any(result.get(count) for count in IDLE_COLLECT_COUNTS) and (
        job is None or job["status"] == JobStatus.PENDING.value
    )


@action_title("Submit LCC Predictions")
@crontab_schedule("0 */4 * * *")
@activity_logger(on_start=False, quiet_when=submit_was_idle)
async def action_submit_predictions(
    integration, action_config: SubmitPredictionsConfig
) -> dict:
    return await run_monitor(integration, get_monitor_config(integration), lambda monitor: monitor.submit())


@action_title("Collect LCC Events")
@crontab_schedule("15 */4 * * *")
@activity_logger(on_start=False, quiet_when=collect_was_idle)
async def action_pull_events(integration, action_config: PullEventsConfig) -> dict:
    return await run_monitor(integration, action_config, lambda monitor: monitor.collect())


@action_title("Check Prediction Status")
@activity_logger()
async def action_check_prediction_status(
    integration, action_config: CheckPredictionStatusConfig
) -> dict:
    """Report how the latest prediction is doing in OlmoEarth.

    Reads only, so it takes no run lock and is safe while another action runs.
    """
    integration_id = str(integration.id)
    config = get_monitor_config(integration)
    async with client_for(integration, reads_global_map=config.reads_global_map) as api:
        monitor = monitor_for(integration_id, config, api)
        return await monitor.status()


@action_title("Create EarthRanger Event Type")
@activity_logger()
async def action_create_event_type(
    integration, action_config: CreateEventTypeConfig
) -> dict:
    """Add the default event type to each connected EarthRanger site that lacks it."""
    return await create_default_event_type(str(integration.id), action_config.category)


@action_title("Reset Monitor")
@activity_logger()
async def action_reset_monitor(integration, action_config: ResetMonitorConfig) -> dict:
    """Forget the monitor's saved state, so it starts again from its settings.

    For a monitor whose project was changed, or a test monitor to start over. It
    needs no monitor settings and no OlmoEarth token: it only removes what is saved.
    """
    now = datetime.now(timezone.utc)
    if action_config.confirm_on != now.date():
        raise IntegrationConfigurationError(
            "Reset Monitor was not confirmed. Set \"Confirm with today's date (UTC)\" "
            f"to today's date, which is {now.date().isoformat()} in UTC, and run it "
            "again. Nothing was changed."
        )
    integration_id = str(integration.id)
    # The same lock as the other actions: a run in progress would write the state
    # back after it was removed.
    if not await state_manager.set_if_absent(
        integration_id, STATE_ACTION, source_id="lock", ttl_seconds=RUN_LOCK_TTL_SECONDS
    ):
        return {"status": "already_running"}
    try:
        result = await reset_monitor(state_manager, integration_id, now)
    finally:
        await state_manager.delete_state(integration_id, STATE_ACTION, source_id="lock")
    extra = _saved_extra_date(integration)
    if result["status"] == "reset" and extra and extra <= now.date().isoformat():
        result["warning"] = (
            f"\"Extra prediction on\" is still set to {extra}. The monitor no longer "
            "knows that date has run, so the next Submit LCC Predictions run sends a "
            "new prediction for it. Clear the field first if that is not wanted."
        )
    return result


def _saved_extra_date(integration) -> str:
    """The monitor's Extra prediction on date as saved, or "". Read without
    validating the settings: a reset has to work when they are incomplete."""
    saved = find_config_for_action(getattr(integration, "configurations", None) or [], "pull_events")
    value = (getattr(saved, "data", None) or {}).get("extra_prediction_on")
    return value if isinstance(value, str) else ""
