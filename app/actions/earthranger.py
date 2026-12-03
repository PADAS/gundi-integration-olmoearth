"""The few EarthRanger calls needed to set up the event type detections arrive as.

Plain arguments in, EarthRanger's JSON out. Nothing here knows about Gundi, and
nothing is retried: the caller decides what a failure means.
"""

from typing import Optional

import httpx

# EarthRanger's own web client, which the password login is issued to.
LOGIN_CLIENT_ID = "das_web_client"
TIMEOUT_SECONDS = 30


class EarthRangerError(Exception):
    """EarthRanger answered with an error status."""

    def __init__(self, status_code: int, detail: str = ""):
        self.status_code = status_code
        self.detail = detail
        super().__init__(f"HTTP {status_code}: {detail}" if detail else f"HTTP {status_code}")


class EarthRangerUnreachable(Exception):
    """EarthRanger did not answer."""


def _client(**kwargs) -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=TIMEOUT_SECONDS, **kwargs)


def _data(response: httpx.Response):
    if response.is_error:
        raise EarthRangerError(response.status_code, response.text[:500])
    body = response.json()
    return body.get("data", body) if isinstance(body, dict) else body


class EarthRangerSite:
    """One EarthRanger site, addressed by its URL and a bearer token."""

    def __init__(self, base_url: str, token: str):
        self.base_url = base_url.rstrip("/")
        self._client = _client(
            base_url=self.base_url, headers={"Authorization": f"Bearer {token}"}
        )

    async def __aenter__(self) -> "EarthRangerSite":
        return self

    async def __aexit__(self, *exc) -> None:
        await self._client.aclose()

    async def _send(self, method: str, path: str, **kwargs) -> httpx.Response:
        try:
            return await self._client.request(method, path, **kwargs)
        except httpx.TransportError as exc:
            raise EarthRangerUnreachable(str(exc) or type(exc).__name__) from exc

    async def event_categories(self) -> list[dict]:
        data = _data(await self._send("GET", "/api/v1.0/activity/events/categories"))
        return [item for item in data or [] if isinstance(item, dict)]

    async def event_type(self, value: str) -> Optional[dict]:
        """The event type with this value, or None when the site has none."""
        response = await self._send("GET", f"/api/v2.0/activity/eventtypes/{value}")
        if response.status_code == 404:
            return None
        return _data(response)

    async def create_event_type(self, event_type: dict) -> dict:
        return _data(
            await self._send("POST", "/api/v2.0/activity/eventtypes/", json=event_type)
        )


async def login(base_url: str, username: str, password: str) -> str:
    """Exchange a username and password for a bearer token."""
    try:
        async with _client() as client:
            response = await client.post(
                f"{base_url.rstrip('/')}/oauth2/token",
                data={
                    "grant_type": "password",
                    "username": username,
                    "password": password,
                    "client_id": LOGIN_CLIENT_ID,
                },
            )
    except httpx.TransportError as exc:
        raise EarthRangerUnreachable(str(exc) or type(exc).__name__) from exc
    if response.is_error:
        raise EarthRangerError(response.status_code, response.text[:500])
    return response.json()["access_token"]
