"""One LCC monitor per saved Gundi integration."""

import json
from datetime import date
from enum import Enum
from typing import Any, Dict, List, Optional
from uuid import UUID

import pydantic
from shapely.geometry import shape
from shapely.geometry.base import BaseGeometry

from app.services.utils import FieldWithUIOptions, UIOptions

from .core import (
    AuthActionConfiguration,
    ExecutableActionMixin,
    GenericActionConfiguration,
    PullActionConfiguration,
    ReferenceActionConfiguration,
)


class AuthenticateConfig(AuthActionConfiguration, ExecutableActionMixin):
    api_token: pydantic.SecretStr = FieldWithUIOptions(
        ..., title="OlmoEarth API token", ui_options=UIOptions(widget="password")
    )


class Cadence(str, Enum):
    WEEKLY = "weekly"
    MONTHLY = "monthly"
    QUARTERLY = "quarterly"
    ANNUAL = "annual"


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


def polygon_geometry(value: dict) -> dict:
    polygon_shape(value)
    return value


def polygon_shape(value: dict) -> BaseGeometry:
    """The shapely geometry for a regional, valid WGS84 (Multi)Polygon."""
    try:
        geom = shape(value)
        if (
            geom.geom_type not in ("Polygon", "MultiPolygon")
            or geom.is_empty
            or not geom.is_valid
        ):
            raise ValueError("Expected a nonempty valid Polygon or MultiPolygon")
        xmin, ymin, xmax, ymax = geom.bounds
        if (
            not (-180 <= xmin <= xmax <= 180 and -90 <= ymin <= ymax <= 90)
            or xmax - xmin >= 180
        ):
            raise ValueError(
                "Use a regional WGS84 polygon that does not cross the antimeridian"
            )
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError("Expected a GeoJSON Polygon or MultiPolygon geometry") from exc
    return geom


def _reference(action: str, params: Optional[dict] = None, target: str = "self") -> dict:
    """A ``gundi:reference`` ui_schema annotation: the portal fills the field from a
    reference action's options. It deliberately sets no ``ui:widget``, so portals
    without reference support keep showing a plain text field.

    ``target`` says whose action it is: this integration's (``"self"``) or that of
    the destinations it is connected to (``"destination"``)."""
    return {"action": action, "target": target, "params": params or {}, "allow_free_text": True}


MAX_IMAGERY_LAG_DAYS = 730


class PullEventsConfig(PullActionConfiguration):
    viewer_config_id: Optional[UUID] = FieldWithUIOptions(
        None,
        title="Public OlmoEarth viewer config",
        description="Completed predictions and results will be published in this existing public viewer before events are sent.",
    )
    project_id: UUID = FieldWithUIOptions(
        ...,
        title="OlmoEarth project",
        description="The project's UUID, as in its Studio URL (/projects/<uuid>).",
    )
    model_id: UUID = FieldWithUIOptions(
        ...,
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
    schedule_start: date = FieldWithUIOptions(
        ...,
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

    @pydantic.root_validator
    def require_selected_types(cls, values):
        if not values.get("select_all_types") and not values.get("post_change_types"):
            raise ValueError("Select at least one change type or enable Select all")
        return values

    @classmethod
    def ui_schema(cls, *args, **kwargs):
        ui = super().ui_schema(*args, **kwargs)
        # The portal does not keep schema order; the model list depends on the
        # project, so the project comes first.
        ui["ui:order"] = [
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
            "event_type",
            "*",
        ]
        ui.setdefault("project_id", {})["gundi:reference"] = _reference("list_projects")
        # $data paths start at the field's containing object, so a sibling is its key.
        ui.setdefault("model_id", {})["gundi:reference"] = _reference(
            "list_models", {"project_id": {"$data": "project_id"}}
        )
        # The EarthRanger integration's own reference action, run at the destination.
        ui.setdefault("event_type", {})["gundi:reference"] = _reference(
            "list_event_types", target="destination"
        )
        return ui

    @property
    def selected_types(self) -> List[str]:
        types = list(PostChange) if self.select_all_types else self.post_change_types
        return [value.value for value in types]


class SubmitPredictionsConfig(PullActionConfiguration):
    run_on_schedule: bool = pydantic.Field(
        False,
        title="Enable scheduled prediction submission",
        description="Uses the saved Collect LCC events configuration. Running manually also submits a due prediction.",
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
