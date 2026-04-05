from __future__ import annotations

import asyncio

import httpx

from polymarket_nba_collector.clients import DataClient


def test_data_client_retries_on_429_then_succeeds() -> None:
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        if attempts["count"] == 1:
            return httpx.Response(status_code=429, json={"error": "rate limited"})
        return httpx.Response(status_code=200, json=[])

    async def run() -> None:
        client = DataClient(
            base_url="https://data-api.polymarket.com",
            timeout_seconds=5,
            max_concurrency=2,
            transport=httpx.MockTransport(handler),
        )
        try:
            rows = await client.fetch_trades_page(event_id="1", limit=1000, offset=0)
            assert rows == []
        finally:
            await client.close()

    asyncio.run(run())
    assert attempts["count"] >= 2