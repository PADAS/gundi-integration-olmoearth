"""Select dated Sentinel-2 evidence; never substitute an image across the change."""

import math
from datetime import datetime, timedelta, timezone
from io import BytesIO

from PIL import Image, ImageDraw
from shapely.geometry import box, shape

COLLECTION = "sentinel-2-l2a"
# A bright yellow that stands out against vegetation, soil, water and cloud.
OUTLINE_COLOR = (255, 221, 0)


def thumbnail_area(event):
    west, south, east, north = shape(event["geometry"]["geometry"]).bounds
    # At least ~1 km across, with context around larger changes.
    lat = (south + north) / 2
    lon = (west + east) / 2
    dy = max((north - south) * .65, .0045)
    dx = max((east - west) * .65, .0045 / max(.05, math.cos(math.radians(lat))))
    bounds = [lon - dx, lat - dy, lon + dx, lat + dy]
    if not (-180 <= bounds[0] < bounds[2] <= 180 and -85 <= bounds[1] < bounds[3] <= 85):
        raise ValueError("Thumbnail bounds cross the supported map extent")
    return bounds


def thumbnail_filename(event: dict, side: str, collected_on: str) -> str:
    """A name that says what the image shows, as EarthRanger lists attachments:
    "Before - new building - Sentinel-2 - 30 Jul 2026.png"."""
    change = event["event_details"].get("change_outcome")
    day = datetime.fromisoformat(collected_on[:10])
    parts = [side.capitalize()]
    if change:
        parts.append(str(change).replace("_", " "))
    parts += ["Sentinel-2", f"{day.day} {day:%b %Y}"]
    return " - ".join(parts) + ".png"


async def select_thumbnail(api, event, side, today):
    details = event["event_details"]
    value = details.get("ts_start" if side == "before" else "ts_end")
    if not value:
        return None
    # Dates are model estimates. Keep before/after on strictly opposite days.
    at = datetime.fromisoformat(value[:10]).replace(tzinfo=timezone.utc)
    if side == "before":
        start, end = at - timedelta(days=90), at - timedelta(microseconds=1)
    else:
        start, end = at + timedelta(days=1), at + timedelta(days=91)
    end = min(end, today)
    if start > end:
        return None
    bounds = thumbnail_area(event)
    region = box(*bounds)
    records = await api.search_scenes({
        "collection": {"eq": COLLECTION},
        "intersects_geometry": region.__geo_interface__,
        "collected_at": {"gte": start.isoformat(), "lte": end.isoformat()},
        "cloud_cover": {"gte": 0, "lte": 20},
        "sort_by": "collected_at", "sort_direction": "desc" if side == "before" else "asc",
        "limit": 1000,
    })
    for scene in records:
        props = scene["properties"]
        # Avoid partially covered thumbnails. No cloud-free guarantee at pixel level.
        if shape(props["geometry"]).covers(region):
            date = props["collected_at"][:10]
            return {
                "filename": thumbnail_filename(event, side, date),
                "query": {
                    "collection": COLLECTION, "bbox": bounds, "width": 512,
                    "filters": {"id": {"inc": [scene["id"]]}},
                    "render_config": {
                        "bands": ["B04", "B03", "B02"], "max_items": 1,
                        "color_formula": "Gamma RGB 3.5 Saturation 1.2 Sigmoidal RGB 15 0.35",
                    },
                },
            }
    return None


def outline_change(png: bytes, bounds: list, geometry: dict) -> bytes:
    """The thumbnail with the change's polygon drawn on it, as an outline only.

    OlmoEarth renders imagery without overlays, so the outline is drawn here. The
    image covers ``bounds`` (west, south, east, north); over a thumbnail's 1 to 2 km
    a linear map from degrees to pixels is accurate to well under a pixel.
    """
    image = Image.open(BytesIO(png))
    if image.mode != "RGB":
        image = image.convert("RGB")
    width, height = image.size
    west, south, east, north = bounds

    def pixel(lon: float, lat: float) -> tuple:
        return (
            (lon - west) / (east - west) * width,
            (north - lat) / (north - south) * height,
        )

    area = shape(geometry)
    polygons = getattr(area, "geoms", [area])
    draw = ImageDraw.Draw(image)
    line = max(2, round(width / 256))
    for polygon in polygons:
        for ring in (polygon.exterior, *polygon.interiors):
            draw.line([pixel(x, y) for x, y in ring.coords], fill=OUTLINE_COLOR,
                      width=line, joint="curve")
    out = BytesIO()
    image.save(out, format="PNG")
    return out.getvalue()
