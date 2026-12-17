"""One LCC monitor per saved Gundi integration."""

import json
from datetime import date
from enum import Enum
from typing import Any, Dict, List, Optional
from uuid import UUID

import pydantic

from app.olmoearth.geometry import polygon_geometry
from app.services.utils import FieldWithUIOptions, UIOptions

from .core import (
    AuthActionConfiguration,
    ExecutableActionMixin,
    GenericActionConfiguration,
    PullActionConfiguration,
    ReferenceActionConfiguration,
)


class AuthenticateConfig(AuthActionConfiguration, ExecutableActionMixin):
    # Monthly monitors read the public land change map and render thumbnails with the
    # deployment's own token (OLMOEARTH_API_TOKEN_FILE) when it is set. Everything that works in the integration's own OlmoEarth
    # projects (the project and model lists, weekly monitors) needs this token.
    api_token: Optional[pydantic.SecretStr] = FieldWithUIOptions(
        None,
        title="OlmoEarth API token (optional)",
        description="Monthly monitors can leave this empty and use the connector's own token. Weekly monitors need a token of your own.",
        ui_options=UIOptions(widget="password"),
    )

    @pydantic.validator("api_token", pre=True)
    def blank_token_is_none(cls, value):
        # The portal's password field submits "" when left empty, which the form
        # allows; it means no token of the integration's own.
        secret = value.get_secret_value() if isinstance(value, pydantic.SecretStr) else value
        return None if isinstance(secret, str) and not secret.strip() else value


class Cadence(str, Enum):
    WEEKLY = "weekly"
    MONTHLY = "monthly"


class ChangeConfidence(str, Enum):
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


# The median confidence of a change's pixels each level asks for. Low is what the
# Land Change page shows by default.
CONFIDENCE_PCT = {ChangeConfidence.HIGH: 90, ChangeConfidence.MEDIUM: 80, ChangeConfidence.LOW: 50}


class PostChange(str, Enum):
    VEGETATION_GROWTH = "vegetation_growth"
    NEW_BUILDING = "new_building"
    NEW_ROAD = "new_road"
    NEW_INFRASTRUCTURE = "new_infrastructure"
    NEW_CROP_FIELD = "new_crop_field"
    NEW_AQUAFARM = "new_aquafarm"
    SITE_CLEARING = "site_clearing"
    WATER_EXPAND = "water_expand"
    MINING = "mining"
    NEW_CROP_STRUCTURE = "new_crop_structure"
    SELECTIVE_LOGGING = "selective_logging"
    LANDSLIDE = "landslide"
    SETTLEMENT = "settlement"


def _reference(action: str, params: Optional[dict] = None, target: str = "self") -> dict:
    """A ``gundi:reference`` ui_schema annotation: the portal fills the field from a
    reference action's options. It deliberately sets no ``ui:widget``, so portals
    without reference support keep showing a plain text field.

    ``target`` says whose action it is: this integration's (``"self"``) or that of
    the destinations it is connected to (``"destination"``)."""
    return {"action": action, "target": target, "params": params or {}, "allow_free_text": True}


MAX_IMAGERY_LAG_DAYS = 730

# Weekly monitors submit their own ("tasked") predictions; monthly monitors read the
# global land change map OlmoEarth publishes each month. Only monthly monitors are
# offered for now. Weekly monitors are paused, not removed: their code
# (tasked_monitor.py) and tests stay, and turning this on shows the frequency and the
# settings only they use (WEEKLY_ONLY_FIELDS) on the form again.
WEEKLY_MONITORS_ENABLED = False
WEEKLY_ONLY_FIELDS = (
    "project_id",
    "model_id",
    "viewer_config_id",
    "cadence",
    "schedule_start",
    "extra_prediction_on",
    "imagery_lag_days",
)
# What a weekly monitor cannot run without, now that the form may leave it out.
WEEKLY_REQUIRED_FIELDS = ("project_id", "model_id", "schedule_start")


class PullEventsConfig(PullActionConfiguration):
    viewer_config_id: Optional[UUID] = FieldWithUIOptions(
        None,
        title="Public OlmoEarth viewer config",
        description="Completed predictions and results will be published in this existing public viewer before events are sent.",
    )
    project_id: Optional[UUID] = FieldWithUIOptions(
        None,
        title="OlmoEarth project",
        description="The project's UUID, as in its Studio URL (/projects/<uuid>).",
    )
    model_id: Optional[UUID] = FieldWithUIOptions(
        None,
        title="LCC model",
        description="The model's UUID, as in its Studio URL. Use a model configured to vectorize post_change and emit ISO date properties.",
    )
    # The portal's polygon widget shows the area on a map, where it can be drawn or
    # imported from GeoJSON (pasted, or uploaded as a file). It keeps the geometry as
    # JSON text in a string field, so the schema advertises a string and parse_area
    # turns the text into a dict. A portal without the widget shows a text field.
    area_of_interest: Dict[str, Any] = FieldWithUIOptions(
        ...,
        title="Area of interest",
        description="Draw the area on the map, or import a GeoJSON polygon by pasting it or uploading a file. The map takes one polygon without holes.",
        ui_options=UIOptions(widget="polygon"),
    )
    cadence: Cadence = FieldWithUIOptions(
        Cadence.MONTHLY,
        title="Prediction frequency",
        ui_options=UIOptions(widget="select"),
    )
    schedule_start: Optional[date] = FieldWithUIOptions(
        None,
        title="First prediction date (UTC)",
        description="The schedule starts from the first date on or after today; changing this or the frequency restarts it.",
    )
    extra_prediction_on: Optional[date] = FieldWithUIOptions(
        None,
        title="Extra prediction on (UTC)",
        description="One prediction on this date, on top of the schedule. Set it to today to send one now. Each date runs once.",
    )
    imagery_lag_days: int = FieldWithUIOptions(
        14,
        ge=0,
        le=MAX_IMAGERY_LAG_DAYS,
        title="Imagery lag (days)",
        description="Each prediction's reference date is its prediction date minus this many days. Keep 14 for a model that only looks back from the reference date. A model that also needs imagery after the reference date needs a lag longer than that later period; Submit LCC Predictions says how long when it can tell. Applies to new predictions.",
    )
    select_all_types: bool = FieldWithUIOptions(True, title="Select all change types")
    post_change_types: List[PostChange] = FieldWithUIOptions(
        default_factory=list,
        title="Change types",
        unique_items=True,
        ui_options=UIOptions(widget="select"),
    )
    changes_since: Optional[date] = pydantic.Field(
        None,
        description="Optional fixed event-date cutoff. Never advanced as an ingestion watermark.",
    )
    change_confidence: ChangeConfidence = FieldWithUIOptions(
        ChangeConfidence.HIGH,
        title="Change confidence",
        description="How sure the map must be that a place changed. High: half of a change's pixels are at least 90% likely to have changed. Medium: 80%. Low: 50%, as the Land Change page shows by default. Monthly monitors; applies from the next run.",
        ui_options=UIOptions(widget="select"),
    )
    include_thumbnails: bool = FieldWithUIOptions(
        False, title="Attach before and after satellite thumbnails",
        description="Attach Sentinel-2 images within 90 days on each side of the change, with scene cloud cover at most 20%. Missing imagery does not prevent events. Applies to new predictions.",
    )
    event_type: str = FieldWithUIOptions(
        "olmoearth_detection",
        min_length=1,
        title="EarthRanger event type",
        description="The event type detections arrive as. Pick one from the connected EarthRanger site, or run Create EarthRanger Event Type to add the default one there.",
    )

    class Config:
        @staticmethod
        def schema_extra(schema, model):
            schema["properties"]["area_of_interest"]["type"] = "string"
            if not WEEKLY_MONITORS_ENABLED:
                # Left out of the published form, so monitors are monthly. Saved
                # values stay in the configuration and still validate.
                for name in WEEKLY_ONLY_FIELDS:
                    schema["properties"].pop(name, None)
                schema["required"] = [
                    name for name in schema.get("required", []) if name not in WEEKLY_ONLY_FIELDS
                ]

    @pydantic.validator("area_of_interest", pre=True)
    def parse_area(cls, value):
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError as exc:
                raise ValueError("Area must be GeoJSON geometry text") from exc
        return value

    _valid_area = pydantic.validator("area_of_interest", allow_reuse=True)(
        polygon_geometry
    )

    @pydantic.validator("cadence", pre=True)
    def retired_cadence_is_monthly(cls, value):
        # Monitors saved with a frequency since removed keep running monthly.
        return Cadence.MONTHLY if value in ("quarterly", "annual") else value

    @pydantic.root_validator
    def require_selected_types(cls, values):
        if not values.get("select_all_types") and not values.get("post_change_types"):
            raise ValueError("Select at least one change type or enable Select all")
        return values

    @pydantic.root_validator
    def weekly_needs_its_settings(cls, values):
        if values.get("cadence") == Cadence.WEEKLY:
            missing = [name for name in WEEKLY_REQUIRED_FIELDS if values.get(name) is None]
            if missing:
                raise ValueError(f"A weekly monitor needs {', '.join(missing)}")
        return values

    @property
    def reads_global_map(self) -> bool:
        """Monthly monitors read the global land change map; weekly ones submit their
        own predictions. WEEKLY_MONITORS_ENABLED changes only what the form offers."""
        return self.cadence == Cadence.MONTHLY

    @classmethod
    def ui_schema(cls, *args, **kwargs):
        ui = super().ui_schema(*args, **kwargs)
        # The portal does not keep schema order; the model list depends on the
        # project, so the project comes first.
        order = [
            "project_id",
            "model_id",
            "area_of_interest",
            "cadence",
            "schedule_start",
            "extra_prediction_on",
            "imagery_lag_days",
            "select_all_types",
            "post_change_types",
            "changes_since",
            "change_confidence",
            "event_type",
            "*",
        ]
        if WEEKLY_MONITORS_ENABLED:
            ui.setdefault("project_id", {})["gundi:reference"] = _reference("list_projects")
            # $data paths start at the field's containing object, so a sibling is its key.
            ui.setdefault("model_id", {})["gundi:reference"] = _reference(
                "list_models", {"project_id": {"$data": "project_id"}}
            )
        else:
            # The form rejects an order naming a field the schema does not have.
            order = [name for name in order if name not in WEEKLY_ONLY_FIELDS]
            for name in WEEKLY_ONLY_FIELDS:
                ui.pop(name, None)
        ui["ui:order"] = order
        # The EarthRanger integration's own reference action, run at the destination.
        ui.setdefault("event_type", {})["gundi:reference"] = _reference(
            "list_event_types", target="destination"
        )
        return ui

    @property
    def selected_types(self) -> List[str]:
        types = list(PostChange) if self.select_all_types else self.post_change_types
        return [value.value for value in types]

    @property
    def confidence_pct(self) -> int:
        return CONFIDENCE_PCT[self.change_confidence]


class SubmitPredictionsConfig(PullActionConfiguration):
    run_on_schedule: bool = pydantic.Field(
        False,
        title="Enable scheduled prediction submission",
        description="Weekly monitors only: monthly monitors read OlmoEarth's monthly global map and submit nothing. Uses the saved Collect LCC events configuration. Running manually also submits a due prediction.",
    )


class ListProjectsConfig(ReferenceActionConfiguration):
    """Options for the project field: projects the API token can access."""


class ListModelsConfig(ReferenceActionConfiguration):
    """Options for the model field: finished fine-tuned models in one project."""

    project_id: UUID


class CheckPredictionStatusConfig(GenericActionConfiguration, ExecutableActionMixin):
    """Asks OlmoEarth how the latest prediction is doing. Changes nothing."""


class ResetMonitorConfig(GenericActionConfiguration, ExecutableActionMixin):
    """Forgets everything the monitor has saved, so it starts again from its settings."""

    confirm_on: Optional[date] = FieldWithUIOptions(
        None,
        title="Confirm with today's date (UTC)",
        description="Reset Monitor forgets this monitor's predictions, its schedule position, the changes it has already alerted on and anything waiting to be sent. It runs only when this is today's date, so a saved confirmation stops working the next day. Changes already sent to EarthRanger are sent again as new events when a prediction after the reset finds them.",
    )

    @pydantic.validator("confirm_on", pre=True)
    def empty_is_unconfirmed(cls, value):
        # A cleared date field may arrive as an empty string.
        return None if value == "" else value


class CreateEventTypeConfig(GenericActionConfiguration, ExecutableActionMixin):
    """Adds the default event type to the connected EarthRanger site."""

    category: str = FieldWithUIOptions(
        ...,
        min_length=1,
        title="Event category",
        description="The EarthRanger event category to create the OlmoEarth Detection event type in. Nothing changes if the site already has that event type.",
    )

    @classmethod
    def ui_schema(cls, *args, **kwargs) -> Dict[str, Any]:
        ui = super().ui_schema(*args, **kwargs)
        ui.setdefault("category", {})["gundi:reference"] = _reference(
            "list_event_categories", target="destination"
        )
        return ui
