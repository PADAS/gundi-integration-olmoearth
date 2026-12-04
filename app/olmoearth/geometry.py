"""Validation for the WGS84 polygons that monitored areas and detections use."""

from shapely.geometry import shape
from shapely.geometry.base import BaseGeometry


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
