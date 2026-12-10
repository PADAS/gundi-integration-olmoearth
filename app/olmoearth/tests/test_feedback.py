"""EarthRanger answers become OlmoEarth prediction feedback, in Studio's format."""

import json

import httpx
import pytest

from app.olmoearth.client import OlmoEarthClient
from app.olmoearth.feedback import COMMENT_PREFIX, feedback_from_event
from app.services.errors import IntegrationBadResponseError

SQUARE = {
    "type": "Polygon",
    "coordinates": [[[10, 10], [10.002, 10], [10.002, 10.002], [10, 10.002], [10, 10]]],
}


def event(**answer):
    return {
        "id": "er-event-1",
        "geometry": {"type": "Feature", "geometry": SQUARE, "properties": {}},
        "event_details": {"prediction_id": "p1", "feature_id": "f1", **answer},
    }


def test_event_without_an_answer_has_no_feedback():
    assert feedback_from_event(event()) is None
    assert feedback_from_event(event(oe_feedback_correct="maybe")) is None


def test_no_with_what_is_wrong_and_a_comment():
    feedback = feedback_from_event(event(
        oe_feedback_correct="No",
        oe_feedback_issues=["Incorrect dates", "No change occurred"],
        oe_feedback_comment="  Old quarry,\nnot new ",
    ))
    assert feedback.event_id == "er-event-1" and feedback.prediction_id == "p1"
    assert feedback.body == {
        "prediction_id": "p1",
        "prediction_results_feature_id": "f1",
        "geom": "POINT (10.001000 10.001000)",
        "rating": -1,
        # Studio's lines, in Studio's order, then the comment on one line.
        "comment": "Nothing changed here (false alarm)\nWrong dates\n"
        f"{COMMENT_PREFIX}Old quarry, not new",
    }


@pytest.mark.parametrize("answer, rating", [("yes", 1), ("PARTLY", 0), (" no ", -1)])
def test_rating_matches_studio(answer, rating):
    assert feedback_from_event(event(oe_feedback_correct=answer)).body["rating"] == rating


def test_issues_typed_as_text_count_and_a_yes_drops_them():
    partly = feedback_from_event(event(
        oe_feedback_correct="Partly", oe_feedback_issues="incorrect change type, Other"
    ))
    assert partly.body["comment"] == "Wrong type of change"
    yes = feedback_from_event(event(
        oe_feedback_correct="Yes", oe_feedback_issues=["Incorrect dates"]
    ))
    assert yes.body["comment"] is None


def test_a_changed_answer_changes_the_fingerprint():
    first = feedback_from_event(event(oe_feedback_correct="Yes"))
    assert first.fingerprint == feedback_from_event(event(oe_feedback_correct="yes")).fingerprint
    assert first.fingerprint != feedback_from_event(event(oe_feedback_correct="No")).fingerprint


def test_event_with_a_bare_geometry_or_none():
    bare = {**event(oe_feedback_correct="Yes"), "geometry": SQUARE}
    assert feedback_from_event(bare).body["geom"] == "POINT (10.001000 10.001000)"
    assert feedback_from_event({**bare, "geometry": None}) is None


@pytest.mark.asyncio
async def test_client_creates_and_updates_feedback():
    seen = []

    def respond(request):
        body = json.loads(request.content)
        seen.append((request.method, request.url.path, body))
        return httpx.Response(200, json={"records": [{"id": "fb-1", **body}], "errors": None})

    body = feedback_from_event(event(oe_feedback_correct="No")).body
    async with OlmoEarthClient("https://example.test", "token", transport=httpx.MockTransport(respond)) as api:
        assert await api.create_feedback(body) == "fb-1"
        await api.update_feedback("fb-1", body)
    assert seen[0][:2] == ("POST", "/api/v1/prediction-feedback")
    assert seen[0][2]["prediction_id"] == "p1"
    # The prediction of saved feedback cannot change, so the update leaves it out.
    assert seen[1][:2] == ("PUT", "/api/v1/prediction-feedback/fb-1")
    assert "prediction_id" not in seen[1][2]


@pytest.mark.asyncio
async def test_create_is_not_retried():
    calls = []

    def respond(request):
        calls.append(request)
        return httpx.Response(503)

    async with OlmoEarthClient("https://example.test", "token", transport=httpx.MockTransport(respond)) as api:
        with pytest.raises(Exception):
            await api.create_feedback({"rating": 1})
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_create_without_a_record_is_an_error():
    def respond(request):
        return httpx.Response(200, json={"records": [], "errors": None})

    async with OlmoEarthClient("https://example.test", "token", transport=httpx.MockTransport(respond)) as api:
        with pytest.raises(IntegrationBadResponseError):
            await api.create_feedback({"rating": 1})


def test_event_without_an_id_has_no_feedback():
    unnamed = event(oe_feedback_correct="Yes")
    del unnamed["id"]
    assert feedback_from_event(unnamed) is None


def test_event_as_a_feature_collection_or_a_location():
    answered = event(oe_feedback_correct="Yes")
    collection = {
        "type": "FeatureCollection",
        "features": [{"type": "Feature", "geometry": SQUARE, "properties": {}}],
    }
    assert feedback_from_event({**answered, "geometry": collection}).body["geom"] == (
        "POINT (10.001000 10.001000)"
    )
    located = {**answered, "geometry": None, "location": {"latitude": 1.5, "longitude": 2.5}}
    assert feedback_from_event(located).body["geom"] == "POINT (2.500000 1.500000)"
    gundi = {**answered, "geometry": None, "location": {"lat": 1.5, "lon": 2.5}}
    assert feedback_from_event(gundi).body["geom"] == "POINT (2.500000 1.500000)"


def test_an_unreadable_geometry_falls_back_or_has_no_feedback():
    answered = event(oe_feedback_correct="Yes")
    broken = {"type": "Polygon", "coordinates": "nonsense"}
    assert feedback_from_event({**answered, "geometry": broken}) is None
    located = {**answered, "geometry": broken, "location": {"latitude": 1, "longitude": 2}}
    assert feedback_from_event(located).body["geom"] == "POINT (2.000000 1.000000)"
    assert feedback_from_event({**answered, "geometry": {"type": "FeatureCollection"}}) is None


def test_v1_multiselect_values_are_read():
    picked = [{"name": "Wrong dates", "value": "incorrect dates"}, {"name": "x", "value": None}]
    feedback = feedback_from_event(event(oe_feedback_correct="No", oe_feedback_issues=picked))
    assert feedback.body["comment"] == "Wrong dates"
