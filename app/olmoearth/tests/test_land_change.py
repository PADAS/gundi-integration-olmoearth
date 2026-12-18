"""Reading the global land change map from its CDN: runs, counts and detections."""

import datetime as dt
import io
import json
from xml.sax.saxutils import escape

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from shapely.geometry import box, mapping, shape

from app.olmoearth import land_change as lc
from app.services.errors import IntegrationBadResponseError, IntegrationConfigurationError

BASE = "https://cdn.test/land-change"
LEVEL = lc.DETECTION_LEVEL
# Three level-16 tiles side by side, and a fourth two tiles further on.
X, Y = 34900, 30900
D = dt.date


def tile(dx=0, dy=0):
    return lc.tile_id(X + dx, Y + dy, LEVEL)


def area_over(*offsets, margin=0.2):
    """A polygon covering the middle of the given tiles (so their neighbours stay out)."""
    boxes = [lc.xy_bounds(X + dx, Y + dy, LEVEL) for dx, dy in offsets]
    west = min(b[0] for b in boxes)
    south = min(b[1] for b in boxes)
    east = max(b[2] for b in boxes)
    north = max(b[3] for b in boxes)
    w, h = (east - west) * margin / len(offsets), (north - south) * margin
    return mapping(box(west + w, south + h, east - w, north - h))


def row(cell, post="new_mining_or_quarry", pre="forest_loss", start=D(2026, 8, 1),
        end=D(2026, 11, 1), confidence=80, pixels=10, level=LEVEL):
    return {
        "level": level, "cell_id": cell, "pre_change": pre, "post_change": post,
        "start_from": start, "start_until": start + dt.timedelta(days=31),
        "end_from": end - dt.timedelta(days=31), "end_until": end,
        "confidence_min": confidence, "pixel_count": pixels,
    }


def parquet(rows, row_group_size=2) -> bytes:
    rows = sorted(rows, key=lambda r: (r["level"], r["cell_id"]))
    schema = pa.schema([
        ("level", pa.uint8()), ("cell_id", pa.uint64()),
        ("pre_change", pa.string()), ("post_change", pa.string()),
        ("start_from", pa.date32()), ("start_until", pa.date32()),
        ("end_from", pa.date32()), ("end_until", pa.date32()),
        ("confidence_min", pa.uint8()), ("pixel_count", pa.int64()),
    ])
    sink = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema), sink, row_group_size=row_group_size)
    return sink.getvalue()


class Bucket:
    """A land change folder served as the CDN serves it: listings and range reads."""

    def __init__(self, page_size=1000):
        self.files: dict[str, bytes] = {}
        self.page_size = page_size
        self.ranges = 0

    def add_run(self, run_id, rows=(), run_date="2026-11-22", grid=lc.COUNTS_GRID):
        name = f"z12-16/{lc.tile_token(lc.parent(tile(), 7))}.parquet"
        data = parquet(list(rows))
        self.files[f"{run_id}/lcc_counts_v1/{name}"] = data
        self.files[f"{run_id}/lcc_counts_v1/manifest.json"] = json.dumps({
            "run_date": run_date, "grid": grid, "pixel_area_sq_m": "100.0", "confidence_bucket_pct": "10",
            "bands": [{"levels": [12, 16], "partition_level": 7, "files": [name]}],
            "files": [name], "sizes": {name: len(data)},
        }).encode()

    def add_folder(self, name):
        self.files[f"{name}/lcc.zarr/zarr.json"] = b"{}"

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/land-change/")
        if path == "":
            return self.listing(request.url.params.get("marker", ""))
        data = self.files.get(path)
        if data is None:
            return httpx.Response(404)
        if "range" in request.headers:
            self.ranges += 1
            start, end = map(int, request.headers["range"].removeprefix("bytes=").split("-"))
            return httpx.Response(206, content=data[start : end + 1])
        return httpx.Response(200, content=data)

    def listing(self, marker):
        prefixes = sorted({name.split("/")[0] + "/" for name in self.files})
        prefixes = [p for p in prefixes if p > marker]
        shown, more = prefixes[: self.page_size], len(prefixes) > self.page_size
        body = "".join(
            f"<CommonPrefixes><Prefix>{escape(p)}</Prefix></CommonPrefixes>" for p in shown
        )
        tail = f"<NextMarker>{shown[-1]}</NextMarker>" if more else ""
        xml = (
            "<?xml version='1.0' encoding='UTF-8'?>"
            "<ListBucketResult xmlns='http://doc.s3.amazonaws.com/2006-03-01'>"
            f"<IsTruncated>{'true' if more else 'false'}</IsTruncated>{tail}{body}"
            "</ListBucketResult>"
        )
        return httpx.Response(200, content=xml.encode(), headers={"content-type": "application/xml"})


@pytest.fixture
def bucket(monkeypatch):
    bucket = Bucket()
    transport = httpx.MockTransport(bucket.handle)
    monkeypatch.setattr(lc, "_async_client", lambda: httpx.AsyncClient(transport=transport))
    monkeypatch.setattr(lc, "_client", lambda: httpx.Client(transport=transport))
    return bucket


def test_tile_ids_match_the_counts():
    # A level 7 tile from the 20261201 run's z07-11/4-4-11.parquet.
    real = 1062779143315259392
    assert lc.tile_level(real) == 7
    assert lc.tile_token(lc.parent(real, 4)) == "4-4-11"
    for z, x, y in [(0, 0, 0), (7, 68, 68), (16, X, Y), (16, 65535, 0)]:
        assert lc.tile_xyz(lc.tile_id(x, y, z)) == (z, x, y)
        assert lc.parent(lc.tile_id(x, y, z), z) == lc.tile_id(x, y, z)


def test_tiles_in_area_cover_it():
    area = area_over((0, 0), (1, 0))
    tiles = lc.tiles_in_area(area)
    assert set(tiles.values()) == {(X, Y), (X + 1, Y)}
    assert shape(area).within(
        box(*lc.xy_bounds(X, Y, LEVEL)).union(box(*lc.xy_bounds(X + 1, Y, LEVEL)))
    )


@pytest.mark.asyncio
async def test_the_newest_complete_monthly_run_is_read(bucket):
    bucket.add_run("20261101", run_date="2026-10-25")
    bucket.add_folder("20261201")  # Still uploading: no counts manifest yet.
    bucket.add_run("20261117_lcc_16k_13_t20261117")  # An experiment.
    run = await lc.find_run(BASE)
    assert (run.id, run.run_date) == ("20261101", D(2026, 10, 25))


@pytest.mark.asyncio
async def test_listing_pages_are_followed(bucket):
    bucket.page_size = 1
    for run_id in ("20260901", "20261001", "20261101"):
        bucket.add_run(run_id)
    async with lc._async_client() as http:
        assert await lc.list_run_ids(http, BASE) == ["20261101", "20261001", "20260901"]


@pytest.mark.asyncio
async def test_a_pinned_run_is_read_instead_of_the_newest(bucket):
    bucket.add_run("20261101")
    bucket.add_run("20261201")
    assert (await lc.find_run(BASE, "20261101")).id == "20261101"
    with pytest.raises(IntegrationConfigurationError, match="20260101 has no published counts"):
        await lc.find_run(BASE, "20260101")


@pytest.mark.asyncio
async def test_no_published_run_is_a_configuration_error(bucket):
    bucket.add_folder("20261201")
    with pytest.raises(IntegrationConfigurationError, match="No land change run"):
        await lc.find_run(BASE)


@pytest.mark.asyncio
async def test_counts_in_another_grid_are_refused(bucket):
    bucket.add_run("20261201", grid="s2")
    with pytest.raises(Exception, match="grid 's2'"):
        await lc.find_run(BASE)


@pytest.mark.asyncio
async def test_only_the_areas_tiles_are_read(bucket):
    far = lc.tile_id(X + 40, Y + 40, LEVEL)
    bucket.add_run("20261201", [
        row(tile()), row(tile(1)), row(far), row(far, post="new_road"),
        row(lc.parent(tile(), 12), level=12),
    ])
    run = await lc.find_run(BASE)
    rows = lc.read_counts(BASE, run, sorted(lc.tiles_in_area(area_over((0, 0), (1, 0)))))
    assert sorted(r["cell_id"] for r in rows) == sorted([tile(), tile(1)])


def test_row_groups_without_the_areas_tiles_are_skipped():
    far = lc.tile_id(X + 40, Y + 40, LEVEL)
    data = parquet([row(tile()), row(tile(1)), row(far), row(far)], row_group_size=2)
    metadata = pq.ParquetFile(io.BytesIO(data)).metadata
    assert lc._wanted_row_groups(metadata, LEVEL, sorted([tile(), tile(1)])) == [
        0 if tile() < far else 1
    ]
    assert lc._wanted_row_groups(metadata, 12, [tile()]) == []


RUN = lc.LandChangeRun(id="20261201", run_date=D(2026, 11, 22), manifest={"pixel_area_sq_m": 100.0})


def detections(rows, area, types=("mining",), since=None):
    tiles = lc.tiles_in_area(area)
    return lc.detections_from_counts(rows, tiles, area, RUN, types, since)


def test_neighbouring_tiles_with_the_same_change_are_one_detection():
    area = area_over((0, 0), (1, 0), (2, 0))
    (found,) = detections(
        [
            row(tile(), start=D(2026, 6, 1), end=D(2026, 9, 1), pixels=5),
            row(tile(1), pre="none", start=D(2026, 8, 1), end=D(2026, 12, 1), pixels=7),
            row(tile(1), confidence=40, pixels=1000),  # Below the confidence shown.
        ],
        area,
    )
    # "mining" is the global map's new_mining_or_quarry.
    assert found.change_type == "new_mining_or_quarry"
    assert found.id == f"new_mining_or_quarry:{LEVEL}-{X}-{Y}"
    assert found.changed_on == D(2026, 6, 1)
    props = found.properties
    assert props["ts_start"] == "2026-06-01"
    # The end of the last month a change ended, but no later than the run's imagery.
    assert props["ts_end"] == "2026-11-22"
    assert props["changed_pixels"] == 12 and props["oe_area_sq_km"] == 0.0012
    assert props["pre_change"] == ["forest_loss"]
    assert props["confidence_pct"] == 80 and props["change_score_max_num"] == 204
    # Its tiles, clipped to the area.
    outline = shape(found.geometry)
    tiles = box(*lc.xy_bounds(X, Y, LEVEL)).union(box(*lc.xy_bounds(X + 1, Y, LEVEL)))
    assert outline.equals(tiles.intersection(shape(area)))


def test_tiles_apart_are_separate_detections():
    area = area_over((0, 0), (1, 0), (2, 0))
    found = detections([row(tile()), row(tile(2))], area)
    assert [d.id for d in found] == [
        f"new_mining_or_quarry:{LEVEL}-{X}-{Y}", f"new_mining_or_quarry:{LEVEL}-{X + 2}-{Y}"
    ]


def test_each_change_type_is_its_own_detection():
    area = area_over((0, 0), (1, 0))
    found = detections(
        [row(tile()), row(tile(1), post="new_road"), row(tile(1), post="burned")],
        area, types=("mining", "new_road"),
    )
    assert sorted(d.change_type for d in found) == ["new_mining_or_quarry", "new_road"]


def test_changes_before_the_cutoff_are_left_out():
    area = area_over((0, 0), (1, 0))
    found = detections(
        [row(tile(), start=D(2023, 1, 1)), row(tile(1), start=D(2026, 9, 1))],
        area, since=D(2026, 1, 1),
    )
    (only,) = found
    assert only.changed_on == D(2026, 9, 1) and only.id.endswith(f"{X + 1}-{Y}")


def test_nothing_confident_enough_finds_nothing():
    area = area_over((0, 0))
    assert detections([row(tile(), confidence=40)], area) == []


@pytest.mark.parametrize("bar, kept", [(90, []), (80, ["mixed"]), (50, ["mixed", "unsure"])])
def test_a_change_is_kept_when_most_of_its_pixels_meet_the_bar(bar, kept):
    area = area_over((0, 0), (2, 0))
    rows = [
        # A few very confident pixels do not lift a change whose bulk is less sure.
        row(tile(), confidence=90, pixels=4),
        row(tile(), confidence=80, pixels=6),
        row(tile(2), confidence=90, pixels=1),
        row(tile(2), confidence=60, pixels=9),
    ]
    found = lc.detections_from_counts(
        rows, lc.tiles_in_area(area), area, RUN, ["mining"], min_confidence=bar
    )
    names = {f"{X}-{Y}": "mixed", f"{X + 2}-{Y}": "unsure"}
    assert [names[d.id.rsplit(f"{LEVEL}-", 1)[1]] for d in found] == kept
    for d in found:
        # Its median confidence; the score still shows its most confident pixels.
        assert d.properties["change_score_max_num"] == 230
    assert [d.properties["confidence_pct"] for d in found] == [80, 60][: len(kept)]


def test_the_median_confidence_is_the_middle_pixels_bucket():
    # At an even split, half of the pixels meet the higher bucket.
    assert lc.median_confidence([row(1, confidence=90, pixels=5), row(1, confidence=60, pixels=5)]) == 90
    assert lc.median_confidence([row(1, confidence=90, pixels=4), row(1, confidence=60, pixels=6)]) == 60
    assert lc.median_confidence([row(1, confidence=90, pixels=6), row(1, confidence=60, pixels=4)]) == 90


@pytest.mark.asyncio
async def test_read_detections_end_to_end(bucket):
    bucket.add_run("20261201", [row(tile()), row(tile(1))])
    run = await lc.find_run(BASE)
    (found,) = await lc.read_detections(BASE, run, area_over((0, 0), (1, 0)), ["mining"])
    assert found.properties["changed_pixels"] == 20
    assert found.properties["oe_land_change_run"] == "20261201"
    assert bucket.ranges > 0


def test_selecting_every_type_keeps_types_the_form_does_not_name():
    area = area_over((0, 0), (1, 0), (2, 0))
    found = detections(
        [row(tile()), row(tile(1), post="burned"), row(tile(2), post="none")],
        area, types=(lc.EVERY_CHANGE_TYPE,),
    )
    assert sorted(d.change_type for d in found) == ["burned", "new_mining_or_quarry"]


def test_a_detection_names_its_tiles_as_sites():
    area = area_over((0, 0), (1, 0))
    (found,) = detections([row(tile()), row(tile(1))], area)
    assert found.sites == (f"tile:{LEVEL}-{X}-{Y}", f"tile:{LEVEL}-{X + 1}-{Y}")


def test_an_area_too_large_to_read_is_a_configuration_error():
    huge = mapping(box(10, 10, 15, 15))
    with pytest.raises(IntegrationConfigurationError, match="too large"):
        lc.check_area(huge)
    with pytest.raises(IntegrationConfigurationError, match="too large"):
        lc.tiles_in_area(huge)
    lc.check_area(mapping(box(10, 10, 12, 12)))


@pytest.mark.asyncio
@pytest.mark.parametrize("manifest", [b"{half", b"{}", b'{"run_date": "soon"}', b"[]"])
async def test_an_unreadable_newest_run_is_passed_over(bucket, manifest):
    bucket.add_run("20261201")
    bucket.add_run("20270101")
    bucket.files["20270101/lcc_counts_v1/manifest.json"] = manifest
    assert (await lc.find_run(BASE)).id == "20261201"
    # Asked for by name, it is an error, not another run.
    with pytest.raises(IntegrationBadResponseError, match="20270101"):
        await lc.find_run(BASE, pinned="20270101")


@pytest.mark.asyncio
async def test_a_newest_run_in_another_grid_is_passed_over(bucket):
    bucket.add_run("20261201")
    bucket.add_run("20270101", grid="s2")
    assert (await lc.find_run(BASE)).id == "20261201"


@pytest.mark.asyncio
async def test_no_readable_run_is_a_bad_response(bucket):
    bucket.add_run("20261201", grid="s2")
    with pytest.raises(IntegrationBadResponseError, match="grid"):
        await lc.find_run(BASE)


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", [
    lambda manifest: manifest.pop("sizes"),
    lambda manifest: manifest["bands"][0].pop("levels"),
    lambda manifest: manifest["bands"][0].pop("files"),
    lambda manifest: manifest["bands"][0].update(partition_level="seven"),
    lambda manifest: manifest["bands"][0].update(files={"all.parquet": {}}),
    lambda manifest: manifest.update(sizes={name: True for name in manifest["sizes"]}),
    lambda manifest: manifest.update(sizes={name: -1 for name in manifest["sizes"]}),
    lambda manifest: manifest["bands"][0].update(partition_level=31),
    # Finer than the band's own levels: no tile's file would be found.
    lambda manifest: manifest["bands"][0].update(partition_level=20),
    lambda manifest: (manifest["bands"][0].update(files=[]), manifest.update(sizes={})),
    lambda manifest: manifest["bands"][0].update(levels=[12, 15]),
    lambda manifest: manifest.update(pixel_area_sq_m="100 m2"),
    lambda manifest: manifest.update(pixel_area_sq_m=0),
])
async def test_a_run_whose_manifest_does_not_place_its_counts_is_passed_over(bucket, damage):
    bucket.add_run("20261201")
    bucket.add_run("20270101", [row(tile())])
    name = "20270101/lcc_counts_v1/manifest.json"
    manifest = json.loads(bucket.files[name])
    damage(manifest)
    bucket.files[name] = json.dumps(manifest).encode()
    assert (await lc.find_run(BASE)).id == "20261201"


@pytest.mark.asyncio
async def test_counts_that_are_not_parquet_are_a_bad_response(bucket):
    bucket.add_run("20261201", [row(tile())])
    run = await lc.find_run(BASE)
    (name,) = run.manifest["files"]
    bucket.files[f"20261201/lcc_counts_v1/{name}"] = b"x" * run.manifest["sizes"][name]
    with pytest.raises(IntegrationBadResponseError, match="counts that cannot be read"):
        await lc.read_detections(BASE, run, area_over((0, 0)), ["mining"])


def test_the_site_at_a_point_is_its_tile():
    west, south, east, north = lc.xy_bounds(X, Y, LEVEL)
    assert lc.tile_site_at((west + east) / 2, (south + north) / 2) == f"tile:{LEVEL}-{X}-{Y}"


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", [
    # The file's first and last bytes say Parquet; its footer does not parse.
    lambda data: b"PAR1" + b"\x00" * (len(data) - 8) + b"PAR1",
    lambda data: data[: len(data) // 2] + b"\x00" * (len(data) - len(data) // 2),
])
async def test_counts_with_a_damaged_footer_are_a_bad_response(bucket, damage):
    bucket.add_run("20261201", [row(tile())])
    run = await lc.find_run(BASE)
    (name,) = run.manifest["files"]
    key = f"20261201/lcc_counts_v1/{name}"
    bucket.files[key] = damage(bucket.files[key])
    with pytest.raises(IntegrationBadResponseError, match="counts that cannot be read"):
        await lc.read_detections(BASE, run, area_over((0, 0)), ["mining"])


@pytest.mark.asyncio
async def test_counts_without_a_column_are_a_bad_response(bucket):
    bucket.add_run("20261201", [row(tile())])
    run = await lc.find_run(BASE)
    (name,) = run.manifest["files"]
    sink = io.BytesIO()
    pq.write_table(pa.table({"level": pa.array([LEVEL], pa.uint8())}), sink)
    bucket.files[f"20261201/lcc_counts_v1/{name}"] = sink.getvalue()
    run.manifest["sizes"][name] = len(sink.getvalue())
    with pytest.raises(IntegrationBadResponseError, match="counts without cell_id"):
        await lc.read_detections(BASE, run, area_over((0, 0)), ["mining"])


@pytest.mark.asyncio
async def test_a_counts_read_the_cdn_fails_keeps_its_status(bucket, monkeypatch):
    bucket.add_run("20261201", [row(tile())])
    run = await lc.find_run(BASE)
    transport = httpx.MockTransport(lambda request: httpx.Response(503))
    monkeypatch.setattr(lc, "_client", lambda: httpx.Client(transport=transport))
    with pytest.raises(IntegrationBadResponseError) as raised:
        await lc.read_detections(BASE, run, area_over((0, 0)), ["mining"])
    assert raised.value.status_code == 503


@pytest.mark.asyncio
@pytest.mark.parametrize("drop", [
    {"bands": None}, {"bands": []}, {"bands": [{"levels": [12, 16]}]}, {"sizes": None},
])
async def test_a_manifest_without_its_counts_files_is_passed_over(bucket, drop):
    # Accepted, the run would be read as one without changes and never read again.
    bucket.add_run("20261201")
    bucket.add_run("20270101")
    path = "20270101/lcc_counts_v1/manifest.json"
    manifest = json.loads(bucket.files[path])
    manifest.update(drop)
    bucket.files[path] = json.dumps({k: v for k, v in manifest.items() if v is not None}).encode()
    assert (await lc.find_run(BASE)).id == "20261201"
    with pytest.raises(IntegrationBadResponseError, match="without its counts files"):
        await lc.find_run(BASE, pinned="20270101")


def test_a_tiles_file_is_found_by_name():
    name = f"z12-16/{lc.tile_token(lc.parent(tile(), 7))}.parquet"
    run = lc.LandChangeRun(id="r", run_date=D(2026, 11, 22), manifest={
        "bands": [{"levels": [12, 16], "partition_level": 7, "files": [name]}],
        "sizes": {name: 1},
    })
    assert lc.counts_file(run, tile()) == name
    assert lc.counts_file(run, lc.tile_id(0, 0, LEVEL)) is None


def test_changes_dated_only_to_the_year_say_so():
    area = area_over((0, 0), (1, 0))
    yearly = row(tile(), start=D(2022, 1, 1))
    yearly["start_until"] = D(2023, 1, 1)
    (older,) = detections([yearly, row(tile(1), start=D(2026, 8, 1))], area)
    assert older.properties["change_date_precision"] == "year"
    (recent,) = detections([row(tile(), start=D(2026, 8, 1))], area)
    assert recent.properties["change_date_precision"] == "month"


@pytest.mark.asyncio
@pytest.mark.parametrize("coarse", [
    {"levels": [0, 8], "partition_level": None, "files": ["z00-08/missing.parquet"]},
    {"levels": "all", "files": {}},
    {"levels": [0, 40], "files": []},
    {"levels": [0, 8]},
    None,
])
async def test_a_fault_in_a_band_monitors_never_read_does_not_cost_the_run(bucket, coarse):
    bucket.add_run("20261201", [row(tile())])
    name = "20261201/lcc_counts_v1/manifest.json"
    manifest = json.loads(bucket.files[name])
    manifest["bands"].insert(0, coarse)
    bucket.files[name] = json.dumps(manifest).encode()
    run = await lc.find_run(BASE)
    assert run.id == "20261201"
    (found,) = await lc.read_detections(BASE, run, area_over((0, 0)), ["mining"])
    assert found.properties["changed_pixels"] == 10
