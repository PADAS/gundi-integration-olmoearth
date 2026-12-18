"""OlmoEarth's global land change map, read from its public CDN.

OlmoEarth publishes the map each month as a dated folder (``YYYYMMDD/``) under the
land change URL. Each holds the 10 m GeoZarr map and, built from it, counts of
changed pixels per Web Mercator tile (``lcc_counts_v1/``): Parquet files, one row
per tile, change, start and end month, and confidence bucket. The counts'
``manifest.json`` is written last, so a folder that has one is complete.

A monitor reads the counts of the level-16 tiles (about 600 m across at the
equator) inside its area, and joins neighbouring tiles that saw the same change into
one detection. No account or token is needed.
"""

import asyncio
import bisect
import io
import logging
import math
import re
import xml.etree.ElementTree as ElementTree
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Iterable, Optional

import httpx
from shapely.geometry import box, mapping, shape
from shapely.ops import unary_union
from shapely.prepared import prep

from app.services.errors import (
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
)

from .detection import CHANGE_DATE_PROPERTY, CHANGE_END_PROPERTY, Detection

logger = logging.getLogger(__name__)

COUNTS_FOLDER = "lcc_counts_v1"
MANIFEST = f"{COUNTS_FOLDER}/manifest.json"
# Only the monthly runs are named by a plain date; other folders hold experiments.
RUN_FOLDER = re.compile(r"^(\d{8})/$")
# The counts' grid (Studio's landChange/counts/tiles.ts, olmoearth_run's
# land_change_pyramid): Web Mercator tiles, numbered along a Hilbert curve.
COUNTS_GRID = "web_mercator"
MAX_LEVEL = 30
MERCATOR_MAX_LAT = 85.0511287798
# The finest tiles the counts hold, which detections are built from.
DETECTION_LEVEL = 16
# Changes the Land Change page shows by default: its minimum confidence, in percent.
# A row counts pixels whose confidence is at least its confidence_min.
MIN_CONFIDENCE_PCT = 50
# The most tiles a monitor's area may span (counted over its bounding box): about
# 90,000 square km at the equator. Every tile is tested against the area and looked
# up in the counts on each read, so a far larger area would never finish one.
MAX_AREA_TILES = 250_000
# Selected in place of names: every change the map holds, whatever its legend names.
EVERY_CHANGE_TYPE = "*"
# Legend entries that are not a change, which selecting every type leaves out.
NOT_A_CHANGE = {"none", "nodata"}
# Names monitors saved before the global map's legend may have selected, and the
# global map's name for each.
LEGACY_CHANGE_TYPES = {
    "mining": "new_mining_or_quarry",
    "new_crop_field": "new_agriculture",
    "water_expand": "land_to_water",
}
# Where the detection keeps the model's score, as land_change_link reads it.
CHANGE_SCORE_PROPERTY = "change_score_max_num"
CHANGE_SCORE_MAX = 255
_LISTING_NS = {"s3": "http://doc.s3.amazonaws.com/2006-03-01"}
_COLUMNS = [
    "level", "cell_id", "pre_change", "post_change",
    "start_from", "start_until", "end_until", "confidence_min", "pixel_count",
]
# The counts bin dates by month for the run's last 24 months and by calendar year
# before that; a bin longer than this is a year.
LONGEST_MONTH_DAYS = 31
TIMEOUT = httpx.Timeout(30.0)


def _async_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=TIMEOUT)


def _client() -> httpx.Client:
    return httpx.Client(timeout=TIMEOUT)


@dataclass(frozen=True)
class LandChangeRun:
    """One published month of the global map."""

    # The folder's name, YYYYMMDD; Studio's Land Change page takes it as ``run``.
    id: str
    # The last day of imagery the run used.
    run_date: date
    manifest: dict

    def counts_url(self, base_url: str, path: str) -> str:
        return f"{base_url}/{self.id}/{COUNTS_FOLDER}/{path}"


# Tiles ---------------------------------------------------------------------------


def _hilbert_position(x: int, y: int, level: int) -> int:
    n = 1 << level
    d = 0
    s = n >> 1
    while s >= 1:
        rx = (x // s) & 1
        ry = (y // s) & 1
        d += s * s * ((3 if rx else 0) ^ ry)
        if not ry:
            if rx:
                x, y = n - 1 - x, n - 1 - y
            x, y = y, x
        s >>= 1
    return d


def tile_id(x: int, y: int, level: int) -> int:
    return ((_hilbert_position(x, y, level) << 1) | 1) << (2 * (MAX_LEVEL - level))


def tile_level(cell: int) -> int:
    trailing = (cell & -cell).bit_length() - 1
    return MAX_LEVEL - trailing // 2


def tile_xyz(cell: int) -> tuple[int, int, int]:
    z = tile_level(cell)
    t = cell >> (2 * (MAX_LEVEL - z) + 1)
    x = y = 0
    s = 1
    while s < (1 << z):
        rx = (t >> 1) & 1
        ry = (t ^ rx) & 1
        if ry == 0:
            if rx == 1:
                x, y = s - 1 - x, s - 1 - y
            x, y = y, x
        x += s * rx
        y += s * ry
        t >>= 2
        s <<= 1
    return z, x, y


def parent(cell: int, level: int) -> int:
    lsb = 1 << (2 * (MAX_LEVEL - level))
    return (cell & ~((lsb << 1) - 1)) | lsb


def tile_token(cell: int) -> str:
    """A tile's name in the counts' file names: ``<zoom>-<x>-<y>``."""
    return "-".join(map(str, tile_xyz(cell)))


def _x_of(lng: float, level: int) -> float:
    return (lng + 180) / 360 * (1 << level)


def _y_of(lat: float, level: int) -> float:
    lat = max(-MERCATOR_MAX_LAT, min(MERCATOR_MAX_LAT, lat))
    return (1 - math.asinh(math.tan(math.radians(lat))) / math.pi) / 2 * (1 << level)


def _lng_of(x: float, level: int) -> float:
    return x / (1 << level) * 360 - 180


def _lat_of(y: float, level: int) -> float:
    return math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * y / (1 << level)))))


def xy_bounds(x: int, y: int, level: int) -> tuple[float, float, float, float]:
    """A tile's west, south, east and north edges in degrees."""
    return _lng_of(x, level), _lat_of(y + 1, level), _lng_of(x + 1, level), _lat_of(y, level)


def _tile_range(geom, level: int) -> tuple[int, int, int, int]:
    """The first and last tile column, then row, of a shape's bounding box."""
    west, south, east, north = geom.bounds
    n = 1 << level
    clamp = lambda v: min(n - 1, max(0, math.floor(v)))  # noqa: E731
    return (
        clamp(_x_of(west, level)), clamp(_x_of(east, level)),
        clamp(_y_of(north, level)), clamp(_y_of(south, level)),
    )


def check_area(area: dict, level: int = DETECTION_LEVEL) -> None:
    """Refuse an area too large to read (MAX_AREA_TILES)."""
    x0, x1, y0, y1 = _tile_range(shape(area), level)
    spanned = (x1 - x0 + 1) * (y1 - y0 + 1)
    if spanned > MAX_AREA_TILES:
        raise IntegrationConfigurationError(
            f"The area of interest is too large for a monthly monitor: it spans "
            f"{spanned:,} tiles of the land change map, and at most {MAX_AREA_TILES:,} "
            "can be read. Use a smaller area, or one monitor for each part of it."
        )


def tiles_in_area(area: dict, level: int = DETECTION_LEVEL) -> dict[int, tuple[int, int]]:
    """The tiles at ``level`` that overlap a GeoJSON polygon, as ID to (x, y).
    Blocking for a large area; run it in a thread."""
    check_area(area, level)
    geom = shape(area)
    x0, x1, y0, y1 = _tile_range(geom, level)
    geom = prep(geom)
    tiles = {}
    for y in range(y0, y1 + 1):
        for x in range(x0, x1 + 1):
            if geom.intersects(box(*xy_bounds(x, y, level))):
                tiles[tile_id(x, y, level)] = (x, y)
    return tiles


# Runs ----------------------------------------------------------------------------


async def _get(http: httpx.AsyncClient, url: str, **kwargs) -> httpx.Response:
    try:
        return await http.get(url, **kwargs)
    except httpx.HTTPError as exc:
        raise IntegrationConnectionError(f"Could not reach the land change map at {url}: {exc}") from exc


def _raise_for_status(response: httpx.Response, what: str) -> None:
    if response.status_code >= 400:
        raise IntegrationBadResponseError(
            f"Could not read {what} ({response.status_code}).",
            status_code=response.status_code,
        )


async def list_run_ids(http: httpx.AsyncClient, base_url: str) -> list[str]:
    """The monthly runs' folder names, newest first."""
    ids, marker = [], ""
    while True:
        response = await _get(http, f"{base_url}/", params={"delimiter": "/", "marker": marker})
        _raise_for_status(response, "the list of land change runs")
        try:
            listing = ElementTree.fromstring(response.content)
        except ElementTree.ParseError as exc:
            raise IntegrationBadResponseError(
                "The list of land change runs is not a bucket listing."
            ) from exc
        for prefix in listing.iterfind("s3:CommonPrefixes/s3:Prefix", _LISTING_NS):
            if match := RUN_FOLDER.match(prefix.text or ""):
                ids.append(match.group(1))
        marker = listing.findtext("s3:NextMarker", "", _LISTING_NS)
        if listing.findtext("s3:IsTruncated", "", _LISTING_NS) != "true" or not marker:
            return sorted(set(ids), reverse=True)


def _is_count(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _band_levels(band) -> Optional[tuple[int, int]]:
    """A band's first and last level, or None for a band that does not say."""
    levels = band.get("levels") if isinstance(band, dict) else None
    if (
        isinstance(levels, (list, tuple))
        and len(levels) == 2
        and all(_is_count(level) and level <= MAX_LEVEL for level in levels)
        and levels[0] <= levels[1]
    ):
        return levels[0], levels[1]
    return None


def _band_at(manifest: dict, level: int) -> Optional[dict]:
    """The band holding ``level``'s counts. A band whose levels cannot be read is
    passed by: it may hold levels monitors never read."""
    for band in manifest.get("bands", []):
        levels = _band_levels(band)
        if levels and levels[0] <= level <= levels[1]:
            return band
    return None


def _check_manifest(manifest) -> None:
    """Raise for a manifest that does not say where the counts monitors read are
    (those at DETECTION_LEVEL), as far as counts_file, read_counts and
    detections_from_counts read it. Other bands are not checked: a fault in one
    costs monitors nothing."""
    if not isinstance(manifest, dict):
        raise TypeError("it is not an object")
    if not isinstance(manifest.get("bands"), list) or not isinstance(manifest.get("sizes"), dict):
        raise TypeError("it does not list its counts files")
    band = _band_at(manifest, DETECTION_LEVEL)
    if band is None:
        raise ValueError(f"it has no counts at level {DETECTION_LEVEL}")
    partition = band.get("partition_level")
    # A file holds the tiles under one tile at the partition level, so that level is
    # no finer than the band's own.
    if partition is not None and not (_is_count(partition) and partition <= _band_levels(band)[0]):
        raise TypeError("a band's partition level is not a level above its own")
    files = band["files"]
    if not isinstance(files, list) or not all(isinstance(name, str) for name in files):
        raise TypeError("a band's files are not a list of names")
    if not files:
        raise ValueError(f"it names no counts files at level {DETECTION_LEVEL}")
    for name in files:
        if not _is_count(manifest["sizes"][name]):
            raise TypeError(f"the size of {name} is not a number")
    if pixel_area_sq_m(manifest) is None:
        raise TypeError("its pixel area is not a number")


def pixel_area_sq_m(manifest: dict) -> Optional[float]:
    """A pixel's area in square metres, or None if the manifest's is not a positive
    number. The builder writes its numbers as text ("100.0"), so text counts too."""
    value = manifest.get("pixel_area_sq_m", 100.0)
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        area = float(value)
    except ValueError:
        return None
    return area if math.isfinite(area) and area > 0 else None


async def get_run(http: httpx.AsyncClient, base_url: str, run_id: str) -> Optional[LandChangeRun]:
    """The run in folder ``run_id``, or None while its counts are not published."""
    response = await _get(http, f"{base_url}/{run_id}/{MANIFEST}")
    if response.status_code in (403, 404):
        return None
    _raise_for_status(response, f"land change run {run_id}")
    try:
        manifest = response.json()
        run_date = date.fromisoformat(manifest["run_date"])
    except (ValueError, KeyError, TypeError) as exc:
        raise IntegrationBadResponseError(
            f"Land change run {run_id} has a manifest that cannot be read ({exc!r})."
        ) from exc
    try:
        _check_manifest(manifest)
    except (ValueError, KeyError, TypeError) as exc:
        # Accepted, every tile would find no file, and the run would be read as one
        # without changes, never to be read again.
        raise IntegrationBadResponseError(
            f"Land change run {run_id} has a manifest without its counts files ({exc!r})."
        ) from exc
    if manifest.get("grid") != COUNTS_GRID:
        raise IntegrationBadResponseError(
            f"Land change run {run_id} counts in grid {manifest.get('grid')!r}, "
            f"not {COUNTS_GRID}."
        )
    return LandChangeRun(id=run_id, run_date=run_date, manifest=manifest)


async def find_run(base_url: str, pinned: Optional[str] = None) -> LandChangeRun:
    """The run monitors read: ``pinned`` if set, else the newest complete one.

    A run whose manifest cannot be read is passed over for the one before it, so one
    bad publication does not stop every monitor; it is read once it is fixed.
    """
    unreadable = None
    async with _async_client() as http:
        if pinned:
            run = await get_run(http, base_url, pinned)
            if run is None:
                raise IntegrationConfigurationError(
                    f"Land change run {pinned} has no published counts at {base_url}/{pinned}/."
                )
            return run
        for run_id in await list_run_ids(http, base_url):
            try:
                run = await get_run(http, base_url, run_id)
            except IntegrationBadResponseError as exc:
                if exc.status_code is not None:
                    # The CDN failed, not the run: an older run would fail the same.
                    raise
                logger.warning("Passing over land change run %s: %s", run_id, exc)
                unreadable = unreadable or exc
                continue
            if run is not None:
                return run
    if unreadable:
        raise unreadable
    raise IntegrationConfigurationError(f"No land change run is published at {base_url}/.")


# Counts --------------------------------------------------------------------------


class _RangeFile(io.RawIOBase):
    """A remote file read with HTTP range requests, so Parquet reads only the footer
    and the row groups it needs."""

    def __init__(self, http: httpx.Client, url: str, size: int):
        self.http, self.url, self.size, self.pos = http, url, size, 0

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.pos

    def seek(self, offset, whence=io.SEEK_SET):
        self.pos = {io.SEEK_SET: 0, io.SEEK_CUR: self.pos, io.SEEK_END: self.size}[whence] + offset
        return self.pos

    def readinto(self, buffer) -> int:
        count = min(len(buffer), self.size - self.pos)
        if count <= 0:
            return 0
        headers = {"Range": f"bytes={self.pos}-{self.pos + count - 1}"}
        try:
            response = self.http.get(self.url, headers=headers)
        except httpx.HTTPError as exc:
            raise IntegrationConnectionError(f"Could not read {self.url}: {exc}") from exc
        _raise_for_status(response, self.url)
        data = response.content[:count]
        buffer[: len(data)] = data
        self.pos += len(data)
        return len(data)


def counts_file(run: LandChangeRun, cell: int) -> Optional[str]:
    """The counts file holding a tile's rows, or None if the run has none for it."""
    band = _band_at(run.manifest, tile_level(cell))
    if band is None:
        return None
    if band.get("partition_level") is None:
        return band["files"][0] if band["files"] else None
    low, high = _band_levels(band)
    name = f"z{low:02d}-{high:02d}/{tile_token(parent(cell, band['partition_level']))}.parquet"
    # sizes names every file: a lookup, not a scan of the band's list per tile.
    return name if name in run.manifest["sizes"] else None


def _wanted_row_groups(metadata, level: int, cells: list[int]) -> list[int]:
    """Row groups that may hold one of ``cells`` (sorted): rows are sorted by level,
    then tile ID, so each group's statistics bound the tiles it holds."""
    names = metadata.schema.names
    level_column, cell_column = names.index("level"), names.index("cell_id")
    wanted = []
    for index in range(metadata.num_row_groups):
        group = metadata.row_group(index)
        levels = group.column(level_column).statistics
        if levels is not None and levels.has_min_max and not levels.min <= level <= levels.max:
            continue
        ids = group.column(cell_column).statistics
        if ids is not None and ids.has_min_max:
            at = bisect.bisect_left(cells, ids.min)
            if at == len(cells) or cells[at] > ids.max:
                continue
        wanted.append(index)
    return wanted


def read_counts(base_url: str, run: LandChangeRun, cells: Iterable[int]) -> list[dict]:
    """The count rows of ``cells`` (all at one level). Blocking; run it in a thread."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    by_file = defaultdict(list)
    for cell in cells:
        if name := counts_file(run, cell):
            by_file[name].append(cell)
    rows = []
    with _client() as http:
        for name, file_cells in sorted(by_file.items()):
            file_cells.sort()
            level = tile_level(file_cells[0])
            try:
                raw = _RangeFile(http, run.counts_url(base_url, name), run.manifest["sizes"][name])
                parquet = pq.ParquetFile(io.BufferedReader(raw, buffer_size=1 << 20))
                if missing := sorted(set(_COLUMNS) - set(parquet.schema_arrow.names)):
                    raise IntegrationBadResponseError(
                        f"Land change run {run.id} has counts without "
                        f"{', '.join(missing)} ({name})."
                    )
                groups = _wanted_row_groups(parquet.metadata, level, file_cells)
                if not groups:
                    continue
                table = parquet.read_row_groups(groups, columns=_COLUMNS)
                keep = pc.and_(
                    pc.equal(table["level"], level),
                    pc.is_in(table["cell_id"], value_set=pa.array(file_cells, pa.uint64())),
                )
                rows.extend(table.filter(keep).to_pylist())
            except IntegrationError:
                raise
            # pyarrow reports a damaged file as an Arrow error or an OSError (a bad
            # footer, a short read). Nothing wider: any other error is a fault here.
            except (pa.ArrowException, OSError) as exc:
                # A range read that failed inside pyarrow keeps its own error, which
                # says whether reading again may work.
                cause = exc
                while cause := cause.__cause__ or cause.__context__:
                    if isinstance(cause, IntegrationError):
                        raise cause from None
                raise IntegrationBadResponseError(
                    f"Land change run {run.id} has counts that cannot be read "
                    f"({name}: {type(exc).__name__})."
                ) from exc
    return rows


# Detections ----------------------------------------------------------------------


def wanted_change_types(selected_types: Iterable[str]) -> Optional[set[str]]:
    """The global map's names for the selected types; None for every type."""
    selected = set(selected_types)
    if EVERY_CHANGE_TYPE in selected:
        return None
    return {LEGACY_CHANGE_TYPES.get(name, name) for name in selected}


def tile_site(x: int, y: int, level: int = DETECTION_LEVEL) -> str:
    """A tile as a site ID (Detection.sites)."""
    return f"tile:{level}-{x}-{y}"


def tile_site_at(lon: float, lat: float, level: int = DETECTION_LEVEL) -> str:
    """The site ID of the tile holding a point."""
    n = 1 << level
    x = min(n - 1, max(0, math.floor(_x_of(lon, level))))
    y = min(n - 1, max(0, math.floor(_y_of(lat, level))))
    return tile_site(x, y, level)


def date_precision(rows: list[dict]) -> str:
    """"year" when the earliest start is a calendar-year bin, else "month"."""
    first = min(row["start_from"] for row in rows)
    starts = [row for row in rows if row["start_from"] == first]
    long_bin = any(
        row.get("start_until") and (row["start_until"] - first).days > LONGEST_MONTH_DAYS
        for row in starts
    )
    return "year" if long_bin else "month"


def _what_was_lost(rows: list[dict]) -> list[str]:
    """What the change replaced; "none" only when nothing else was named."""
    lost = {row["pre_change"] for row in rows}
    return sorted(lost - {"none"}) or sorted(lost)


def _components(cells: set[tuple[int, int]]) -> list[list[tuple[int, int]]]:
    """Groups of tiles that share an edge."""
    left, groups = set(cells), []
    while left:
        stack = [left.pop()]
        group = []
        while stack:
            x, y = stack.pop()
            group.append((x, y))
            for neighbour in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1)):
                if neighbour in left:
                    left.remove(neighbour)
                    stack.append(neighbour)
        groups.append(sorted(group))
    return groups


def median_confidence(rows: list[dict]) -> int:
    """The highest confidence bucket that at least half of the rows' pixels reach."""
    rows = sorted(rows, key=lambda row: row["confidence_min"])
    half = sum(row["pixel_count"] for row in rows) / 2
    seen = 0
    for row in rows:
        seen += row["pixel_count"]
        if seen > half:
            return row["confidence_min"]
    return rows[-1]["confidence_min"]


def detections_from_counts(
    rows: Iterable[dict],
    tiles: dict[int, tuple[int, int]],
    area: dict,
    run: LandChangeRun,
    selected_types: Iterable[str],
    changes_since: Optional[date] = None,
    min_confidence: int = MIN_CONFIDENCE_PCT,
    level: int = DETECTION_LEVEL,
) -> list[Detection]:
    """One detection per change type for each group of neighbouring tiles that saw
    it, sorted by ID so pages read in a stable order.

    Only pixels at least MIN_CONFIDENCE_PCT confident count. A detection is kept
    when the median confidence of its pixels is at least ``min_confidence``: nearly
    every changed tile holds some very confident pixels, so a bar on single pixels
    would keep almost every change. A detection's polygon is
    its tiles, clipped to the area; its dates run from the earliest month a change
    started to the end of the latest month one ended.
    """
    wanted = wanted_change_types(selected_types)
    per_tile = defaultdict(lambda: defaultdict(list))
    for row in rows:
        if (
            (row["post_change"] not in NOT_A_CHANGE if wanted is None else row["post_change"] in wanted)
            and row["confidence_min"] >= MIN_CONFIDENCE_PCT
            and row["pixel_count"] > 0
            and not (changes_since and row["start_from"] < changes_since)
        ):
            per_tile[row["post_change"]][tiles[row["cell_id"]]].append(row)
    pixel_area = pixel_area_sq_m(run.manifest)
    area_shape = shape(area)
    detections = []
    for change_type, by_tile in per_tile.items():
        for group in _components(set(by_tile)):
            group_rows = [row for xy in group for row in by_tile[xy]]
            outline = unary_union([box(*xy_bounds(x, y, level)) for x, y in group])
            outline = outline.intersection(area_shape)
            if outline.is_empty or outline.geom_type not in ("Polygon", "MultiPolygon"):
                continue
            first = min(row["start_from"] for row in group_rows)
            last = min(
                max(row["end_until"] for row in group_rows) - timedelta(days=1), run.run_date
            )
            pixels = sum(row["pixel_count"] for row in group_rows)
            confidence = median_confidence(group_rows)
            if confidence < min_confidence:
                continue
            highest = max(row["confidence_min"] for row in group_rows)
            x, y = group[0]
            detections.append(
                Detection(
                    id=f"{change_type}:{level}-{x}-{y}",
                    geometry=mapping(outline),
                    change_type=change_type,
                    changed_on=first,
                    # Its tiles: a change that gains a tile next month still covers
                    # the tile its event is keyed to.
                    sites=tuple(tile_site(x, y, level) for x, y in group),
                    properties={
                        "post_change": change_type,
                        "pre_change": _what_was_lost(group_rows),
                        CHANGE_DATE_PROPERTY: first.isoformat(),
                        CHANGE_END_PROPERTY: max(first, last).isoformat(),
                        "changed_pixels": pixels,
                        "confidence_pct": confidence,
                        CHANGE_SCORE_PROPERTY: round(highest * CHANGE_SCORE_MAX / 100),
                        "oe_area_sq_km": round(pixels * pixel_area / 1e6, 4),
                        "oe_land_change_run": run.id,
                        "change_date_precision": date_precision(group_rows),
                    },
                )
            )
    return sorted(detections, key=lambda detection: detection.id)


async def read_detections(
    base_url: str,
    run: LandChangeRun,
    area: dict,
    selected_types: Iterable[str],
    changes_since: Optional[date] = None,
    min_confidence: int = MIN_CONFIDENCE_PCT,
) -> list[Detection]:
    """The run's detections in ``area``. All of it runs off the event loop: listing
    a large area's tiles and joining their outlines is CPU work, and reading the
    counts blocks on HTTP."""

    def read() -> list[Detection]:
        tiles = tiles_in_area(area)
        rows = read_counts(base_url, run, tiles)
        return detections_from_counts(
            rows, tiles, area, run, selected_types, changes_since, min_confidence
        )

    return await asyncio.to_thread(read)
