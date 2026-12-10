"""Satellite evidence selection and independent attachment delivery."""
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from shapely.geometry import box, mapping

from app.olmoearth.client import OlmoEarthClient
from app.olmoearth.delivery import GundiEventSender
from io import BytesIO

from PIL import Image

from app.olmoearth.imagery import (
    OUTLINE_COLOR,
    outline_change,
    select_thumbnail,
    thumbnail_area,
    thumbnail_filename,
)
from app.actions.tasked_monitor import Monitor
from app.actions.tasked_state import MonitorState
from app.olmoearth.ledger import ThumbnailDelivery
from app.services.errors import IntegrationBadResponseError

NOW = datetime(2026, 11, 19, tzinfo=timezone.utc)
EVENT = {
    "geometry": {"type": "Feature", "geometry": mapping(box(24.97, -13.02, 24.971, -13.019))},
    "event_details": {"ts_start": "2026-08-01", "ts_end": "2026-09-01"},
}


@pytest.mark.asyncio
@pytest.mark.parametrize("side,date,name", [
    ("before", "2026-07-31", "Before - Sentinel-2 - 31 Jul 2026.png"),
    ("after", "2026-09-02", "After - Sentinel-2 - 2 Sep 2026.png"),
])
async def test_selects_covering_scene_and_pins_render_to_scene(side, date, name):
    def scene(id, geom):
        return {"id": id, "properties": {"collected_at": date + "T10:00:00Z", "geometry": mapping(geom)}}
    api = SimpleNamespace(search_scenes=AsyncMock(return_value=[
        scene("partial", box(24.97, -13.02, 24.971, -13.019)),
        scene("full", box(24, -14, 26, -12)),
    ]))
    selected = await select_thumbnail(api, EVENT, side, NOW)
    assert selected["query"]["filters"] == {"id": {"inc": ["full"]}}
    assert selected["filename"] == name
    request = api.search_scenes.call_args.args[0]
    assert request["cloud_cover"]["lte"] == 20
    dates = request["collected_at"]
    if side == "before":
        assert dates["lte"].startswith("2026-07-31")
    else:
        assert dates["gte"].startswith("2026-09-02")


@pytest.mark.asyncio
async def test_missing_dates_does_not_search():
    api = SimpleNamespace(search_scenes=AsyncMock())
    assert await select_thumbnail(api, {**EVENT, "event_details": {}}, "before", NOW) is None
    api.search_scenes.assert_not_awaited()


@pytest.mark.asyncio
async def test_render_uses_auth_header_and_rejects_non_png():
    def respond(request):
        assert request.headers["Authorization"] == "Bearer test-token"
        assert request.url.path == "/api/v1/datasets-imagery/image.png"
        assert "test-token" not in str(request.url)
        return httpx.Response(200, content=b"not png")
    async with OlmoEarthClient("https://example.test", "test-token", transport=httpx.MockTransport(respond)) as api:
        with pytest.raises(IntegrationBadResponseError, match="PNG"):
            await api.render_thumbnail({"width": 512})


@pytest.mark.asyncio
async def test_attachment_upload_uses_returned_event_id():
    sender = GundiEventSender("integration")
    sender._client = SimpleNamespace(post_event_attachments=AsyncMock(return_value=[{"object_id": "attachment"}]))
    await sender.attach("gundi-event", "before.png", b"png")
    sender._client.post_event_attachments.assert_awaited_once_with(event_id="gundi-event", attachments=[("before.png", b"png")])


@pytest.mark.asyncio
async def test_attachment_retry_does_not_resend_events(mocker):
    mocker.patch("app.actions.tasked_monitor.log_action_activity", new_callable=AsyncMock)
    monitor = Monitor("integration", None, SimpleNamespace(render_thumbnail=AsyncMock(return_value=b"png")),
                      SimpleNamespace(set_state=AsyncMock()),
                      SimpleNamespace(send=AsyncMock(), attach=AsyncMock(side_effect=RuntimeError("offline"))), NOW)
    item = ThumbnailDelivery(event_id="event", event=EVENT, side="before", selection={"filename": "before.png", "query": {"width": 512}})
    monitor.state = MonitorState(identity={}, thumbnails=[item])
    await monitor.deliver_thumbnails()
    assert monitor.state.thumbnails[0].attempts == 1
    monitor.sender.send.assert_not_awaited()
    monitor.sender.attach.side_effect = None
    await monitor.deliver_thumbnails()
    assert monitor.state.thumbnails == []
    assert monitor.sender.attach.await_count == 2


@pytest.mark.asyncio
async def test_attachment_failure_stops_after_three_attempts(mocker):
    mocker.patch("app.actions.tasked_monitor.log_action_activity", new_callable=AsyncMock)
    monitor = Monitor("integration", None, SimpleNamespace(render_thumbnail=AsyncMock(side_effect=RuntimeError())),
                      SimpleNamespace(set_state=AsyncMock()), SimpleNamespace(attach=AsyncMock()), NOW)
    monitor.state = MonitorState(identity={}, thumbnails=[ThumbnailDelivery(
        event_id="event", event=EVENT, side="after", attempts=2,
        selection={"filename": "after.png", "query": {}},
    )])
    await monitor.deliver_thumbnails()
    assert not monitor.state.thumbnails
    monitor.sender.attach.assert_not_awaited()


def gray_png(width=512, height=512) -> bytes:
    out = BytesIO()
    Image.new("RGB", (width, height), (90, 90, 90)).save(out, format="PNG")
    return out.getvalue()


def test_outline_is_drawn_around_the_change_and_not_over_it():
    bounds = [0.0, 0.0, 1.0, 1.0]
    square = mapping(box(0.25, 0.25, 0.75, 0.75))
    image = Image.open(BytesIO(outline_change(gray_png(), bounds, square)))
    assert image.size == (512, 512)
    # North is up: the square's edges run along x = 128 and 384, y = 128 and 384.
    for edge in [(128, 256), (384, 256), (256, 128), (256, 384)]:
        assert image.getpixel(edge) == OUTLINE_COLOR
    # Inside and outside stay as the satellite showed them.
    assert image.getpixel((256, 256)) == (90, 90, 90)
    assert image.getpixel((40, 40)) == (90, 90, 90)


def test_outline_draws_every_part_of_a_multipolygon():
    parts = {"type": "MultiPolygon", "coordinates": [
        mapping(box(0.1, 0.1, 0.2, 0.2))["coordinates"],
        mapping(box(0.8, 0.8, 0.9, 0.9))["coordinates"],
    ]}
    image = Image.open(BytesIO(outline_change(gray_png(), [0, 0, 1, 1], parts)))
    assert image.getpixel((round(0.1 * 512), round(0.85 * 512))) == OUTLINE_COLOR
    assert image.getpixel((round(0.8 * 512), round(0.15 * 512))) == OUTLINE_COLOR


@pytest.mark.asyncio
async def test_thumbnail_is_attached_with_the_change_outlined(mocker):
    mocker.patch("app.actions.tasked_monitor.log_action_activity", new_callable=AsyncMock)
    bounds = thumbnail_area(EVENT)
    monitor = Monitor("integration", None, SimpleNamespace(render_thumbnail=AsyncMock(return_value=gray_png())),
                      SimpleNamespace(set_state=AsyncMock()), SimpleNamespace(attach=AsyncMock()), NOW)
    monitor.state = MonitorState(identity={}, thumbnails=[ThumbnailDelivery(
        event_id="event", event=EVENT, side="after",
        selection={"filename": "after.png", "query": {"bbox": bounds}},
    )])
    await monitor.deliver_thumbnails()
    event_id, filename, data = monitor.sender.attach.call_args.args
    image = Image.open(BytesIO(data))
    assert OUTLINE_COLOR in {color for _, color in image.getcolors(512 * 512)}
    assert not monitor.state.thumbnails


@pytest.mark.asyncio
async def test_thumbnail_that_cannot_be_outlined_is_attached_as_rendered(mocker):
    mocker.patch("app.actions.tasked_monitor.log_action_activity", new_callable=AsyncMock)
    monitor = Monitor("integration", None, SimpleNamespace(render_thumbnail=AsyncMock(return_value=b"not a png")),
                      SimpleNamespace(set_state=AsyncMock()), SimpleNamespace(attach=AsyncMock()), NOW)
    monitor.state = MonitorState(identity={}, thumbnails=[ThumbnailDelivery(
        event_id="event", event=EVENT, side="after",
        selection={"filename": "after.png", "query": {"bbox": [0, 0, 1, 1]}},
    )])
    await monitor.deliver_thumbnails()
    assert monitor.sender.attach.call_args.args[2] == b"not a png"
    assert not monitor.state.thumbnails


def test_thumbnail_names_say_what_they_show():
    event = {"event_details": {"change_outcome": "new_building"}}
    assert thumbnail_filename(event, "before", "2026-07-30T10:00:00Z") == (
        "Before - new building - Sentinel-2 - 30 Jul 2026.png"
    )
