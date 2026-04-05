from __future__ import annotations

import asyncio
from typing import Any

import httpx
from tenacity import AsyncRetrying, retry_if_exception_type, stop_after_attempt, wait_exponential_jitter


class RetryableHttpError(RuntimeError):
    def __init__(self, status_code: int, body: str):
        super().__init__(f"Retryable HTTP status {status_code}: {body[:300]}")
        self.status_code = status_code


class RateLimiter:
    def __init__(self, min_interval_seconds: float):
        self._min_interval_seconds = min_interval_seconds
        self._lock = asyncio.Lock()
        self._next_allowed = 0.0

    async def wait(self) -> None:
        loop = asyncio.get_running_loop()
        async with self._lock:
            now = loop.time()
            if now < self._next_allowed:
                await asyncio.sleep(self._next_allowed - now)
            self._next_allowed = loop.time() + self._min_interval_seconds


class BaseApiClient:
    def __init__(
        self,
        base_url: str,
        timeout_seconds: int,
        max_concurrency: int,
        min_interval_seconds: float = 0.05,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        self._client = httpx.AsyncClient(
            base_url=base_url,
            timeout=timeout_seconds,
            transport=transport,
        )
        self._semaphore = asyncio.Semaphore(max_concurrency)
        self._limiter = RateLimiter(min_interval_seconds=min_interval_seconds)

    async def close(self) -> None:
        await self._client.aclose()

    async def _get_json(self, path: str, params: dict[str, Any] | None = None) -> Any:
        async with self._semaphore:
            await self._limiter.wait()
            async for attempt in AsyncRetrying(
                stop=stop_after_attempt(6),
                wait=wait_exponential_jitter(initial=0.5, max=8.0),
                retry=retry_if_exception_type(
                    (
                        httpx.TimeoutException,
                        httpx.NetworkError,
                        RetryableHttpError,
                    )
                ),
                reraise=True,
            ):
                with attempt:
                    response = await self._client.get(path, params=params)
                    if response.status_code in {429} or response.status_code >= 500:
                        raise RetryableHttpError(response.status_code, response.text)
                    response.raise_for_status()
                    return response.json()


class GammaClient(BaseApiClient):
    async def fetch_events_page(
        self,
        *,
        tag_id: int,
        limit: int,
        offset: int,
        start_date_min: str | None = None,
        start_date_max: str | None = None,
        closed: bool | None = None,
    ) -> list[dict[str, Any]]:
        params: dict[str, Any] = {
            "tag_id": tag_id,
            "limit": limit,
            "offset": offset,
        }
        if start_date_min is not None:
            params["start_date_min"] = start_date_min
        if start_date_max is not None:
            params["start_date_max"] = start_date_max
        if closed is not None:
            params["closed"] = str(closed).lower()

        payload = await self._get_json("/events", params=params)
        if isinstance(payload, list):
            return payload
        return []


class DataClient(BaseApiClient):
    async def fetch_trades_page(
        self,
        *,
        event_id: str,
        limit: int,
        offset: int,
    ) -> list[dict[str, Any]]:
        params = {
            "eventId": event_id,
            "limit": limit,
            "offset": offset,
        }
        payload = await self._get_json("/trades", params=params)
        if isinstance(payload, list):
            return payload
        return []