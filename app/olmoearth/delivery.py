"""Delivery of a monitor's outbox batches to Gundi."""

import json
from typing import Optional

import stamina

# app.settings loads before gundi_client_v2 (see app/services/errors.py).
from app.services.errors import IntegrationBadResponseError, IntegrationError
from gundi_client_v2.errors import GundiAPIError
from app.services.gundi import (  # app.settings loads before gundi_client_v2
    GUNDI_API_RETRY,
    GundiClient,
    GundiDataSenderClient,
)


class GundiDeliveryError(IntegrationError):
    """Gundi answered, but did not accept what the monitor sent.

    Deliberately not an IntegrationBadResponseError. That category names the
    provider (OlmoEarth) in the activity log, and the runner redelivers a
    status-less one through PubSub within seconds. A redelivery re-posts the
    whole outbox page, including the events Gundi already accepted, and an
    answer that rejects an event is not going to change in that time. With the
    base category the runner treats the failure as final: the run fails once and
    the outbox is sent again on the next scheduled run.
    """

    default_title = "Gundi did not accept the data"


class GundiRejectedEvents(GundiDeliveryError):
    """Gundi refused a batch and named the events it will not take.

    ``rejected`` maps each such event's position in the batch to Gundi's reason.
    Nothing of the batch was stored, so the other events still have to be sent.
    """

    default_title = "Gundi rejected some events"

    def __init__(self, rejected: dict[int, str]):
        self.rejected = rejected
        super().__init__(f"Gundi rejected {len(rejected)} event(s) of the batch.")


def _reason(errors) -> str:
    text = errors if isinstance(errors, str) else json.dumps(errors, default=str)
    return text[:300]


def _rejections_in_refusal(exc: GundiAPIError, sent: int) -> dict[int, str]:
    """The events a 400 blames, by position; empty when the answer names none.

    Gundi validates a batch as a whole and answers a failed validation with one
    entry per event sent: an empty object for a valid event, the field errors for
    an invalid one. Nothing is stored in that case. Only field errors count: an
    answer carrying ``non_field_errors`` names no event.
    """
    if exc.status_code != 400:
        return {}
    try:
        body = json.loads(exc.detail)
    except (TypeError, ValueError):
        return {}
    if (
        not isinstance(body, list)
        or len(body) != sent
        or not all(isinstance(item, dict) for item in body)
    ):
        return {}
    if any("non_field_errors" in item for item in body):
        # Not a verdict on an event's own fields; it may not be final.
        return {}
    return {index: _reason(item) for index, item in enumerate(body) if item}


@stamina.retry(**GUNDI_API_RETRY)
async def get_gundi_client(integration_id: str) -> GundiDataSenderClient:
    """The integration's Gundi sender, looked up with the template's retry policy.

    ``send_events_to_gundi`` also retries the POST inside one run; the monitor posts
    once per run and leaves resending to its outbox.
    """
    async with GundiClient() as gundi:
        api_key = await gundi.get_integration_api_key(integration_id=str(integration_id))
    if not api_key:
        # A lookup that came back empty, not a rejection of anything sent: left
        # retryable so the runner redelivers the run.
        raise IntegrationBadResponseError(
            f"Gundi returned no API key for integration {integration_id}."
        )
    return GundiDataSenderClient(integration_api_key=api_key)


class GundiEventSender:
    """Posts a batch to Gundi once per call, reusing the client for the run."""

    def __init__(self, integration_id: str):
        self.integration_id = integration_id
        self._client: Optional[GundiDataSenderClient] = None

    async def _gundi(self) -> GundiDataSenderClient:
        if self._client is None:
            self._client = await get_gundi_client(self.integration_id)
        return self._client

    async def send(self, events: list[dict]) -> list[dict]:
        """POST the batch once; raise unless Gundi acknowledged every event.

        Raises GundiRejectedEvents when the answer says which events Gundi will not
        take, so the caller can set those aside instead of sending them forever.
        """
        # Looked up outside the try: only the POST's answer speaks about the events.
        gundi = await self._gundi()
        try:
            response = await gundi.post_events(data=events)
        except GundiAPIError as exc:
            rejected = _rejections_in_refusal(exc, len(events))
            if rejected:
                raise GundiRejectedEvents(rejected) from exc
            raise
        # An "errors" entry in an accepted answer is not known to be final, so it
        # is not treated as a rejection: the whole batch is sent again.
        if (
            not isinstance(response, list)
            or len(response) != len(events)
            or any(not isinstance(item, dict) or item.get("errors") for item in response)
        ):
            raise GundiDeliveryError(
                "Gundi did not acknowledge every event; the batch will be sent again."
            )
        return response

    async def update(self, event_id: str, changes: dict) -> None:
        """PATCH one event once; raise unless Gundi accepted it."""
        # The client raises on an HTTP error; the body only matters if it reports one.
        response = await (await self._gundi()).update_event(event_id=event_id, data=changes)
        if isinstance(response, dict) and response.get("errors"):
            raise GundiDeliveryError(
                f"Gundi did not accept the update to event {event_id}."
            )

    async def attach(self, event_id: str, filename: str, data: bytes) -> None:
        response = await (await self._gundi()).post_event_attachments(
            event_id=event_id, attachments=[(filename, data)]
        )
        if (not isinstance(response, list) or len(response) != 1
                or not isinstance(response[0], dict) or response[0].get("errors")
                or not response[0].get("object_id")):
            raise GundiDeliveryError("Gundi did not acknowledge the thumbnail")
