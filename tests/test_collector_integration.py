from __future__ import annotations

import asyncio
import csv
import logging
from pathlib import Path
from typing import Any

from polymarket_nba_collector.collector import CollectorService
from polymarket_nba_collector.config import Settings
from polymarket_nba_collector.csv_writer import CsvWriter
from polymarket_nba_collector.database import StateStore
from polymarket_nba_collector.models import EventRecord


class FakeDiscoveryService:
    def __init__(self, events: list[EventRecord]):
        self._events = events

    async def discover_backfill_events(self, season_start, now):
        return self._events

    async def discover_runtime_events(self, season_start, season_end, now):
        return self._events


class FakeDataClient:
    def __init__(self, pages: dict[tuple[str, int], list[dict[str, Any]]]):
        self._pages = pages
        self.calls: list[tuple[str, int, int]] = []

    async def fetch_trades_page(self, *, event_id: str, limit: int, offset: int):
        self.calls.append((event_id, limit, offset))
        return self._pages.get((event_id, offset), [])

    async def close(self):
        return None


def _build_trade(event_slug: str, ts: int, index: int) -> dict[str, Any]:
    return {
        "slug": event_slug,
        "conditionId": "cond-1",
        "outcome": "Yes",
        "side": "BUY",
        "price": 0.5,
        "size": 10,
        "timestamp": ts,
        "transactionHash": f"0x{index:064x}",
        "asset": "asset-1",
    }


def _count_csv_rows(output_dir: Path) -> int:
    total = 0
    for path in output_dir.glob("*.csv"):
        with path.open("r", encoding="utf-8", newline="") as fp:
            reader = csv.DictReader(fp)
            total += sum(1 for _ in reader)
    return total


def _make_settings(tmp_path: Path) -> Settings:
    return Settings(
        poll_interval_seconds=5,
        discovery_interval_seconds=600,
        season_start_date="2025-10-01",
        csv_output_dir=tmp_path / "csv",
        state_db_path=tmp_path / "state" / "collector.db",
        request_timeout_seconds=5,
        max_concurrency=4,
        api_base_gamma="https://gamma-api.polymarket.com",
        api_base_data="https://data-api.polymarket.com",
    )


def _make_event() -> EventRecord:
    return EventRecord(
        event_id="239786",
        slug="nba-sas-nyk-2026-03-01",
        title="Spurs vs Knicks",
        start_time_utc="2026-03-01T18:00:00Z",
        end_time_utc="2026-03-01T18:00:00Z",
        active=True,
        closed=True,
    )


def test_backfill_paginates_and_writes_all_rows_once(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    event = _make_event()

    first_page = [_build_trade(event.slug, 1700002000 + i, i) for i in range(1000)]
    second_page = [_build_trade(event.slug, 1700003001, 1001)]
    pages = {
        (event.event_id, 0): first_page,
        (event.event_id, 1000): second_page,
    }

    state = StateStore(settings.state_db_path)
    data_client = FakeDataClient(pages)
    discovery = FakeDiscoveryService([event])
    writer = CsvWriter(settings.csv_output_dir)
    service = CollectorService(
        settings=settings,
        state=state,
        discovery=discovery,
        data_client=data_client,
        writer=writer,
        logger=logging.getLogger("test"),
    )

    try:
        asyncio.run(service.backfill())
    finally:
        asyncio.run(service.shutdown())

    assert _count_csv_rows(settings.csv_output_dir) == 1001

    state2 = StateStore(settings.state_db_path)
    try:
        rows = state2.get_status_snapshot()["rows_written_total"]
    finally:
        state2.close()
    assert rows == 1001


def test_continuous_poll_deduplicates_repeated_pages(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    event = _make_event()
    trades = [_build_trade(event.slug, 1700000001, 1), _build_trade(event.slug, 1700000002, 2)]
    pages = {(event.event_id, 0): trades}

    state = StateStore(settings.state_db_path)
    state.upsert_events([event], "2026-03-01T00:00:00+00:00")
    row = state.get_runtime_events("2025-10-01T00:00:00+00:00", "2026-03-02T00:00:00+00:00")[0]

    data_client = FakeDataClient(pages)
    discovery = FakeDiscoveryService([event])
    writer = CsvWriter(settings.csv_output_dir)
    service = CollectorService(settings, state, discovery, data_client, writer, logging.getLogger("test"))

    async def run_test() -> None:
        await writer.start()
        await service._poll_event(row)
        await service._poll_event(row)
        await writer.stop()

    try:
        asyncio.run(run_test())
    finally:
        asyncio.run(service.shutdown())

    assert _count_csv_rows(settings.csv_output_dir) == 2


def test_overflow_poll_fetches_additional_offsets(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    event = _make_event()

    page0 = [_build_trade(event.slug, 200000 + i, i) for i in range(1000)]
    page1 = [_build_trade(event.slug, 99, 5001)]
    pages = {
        (event.event_id, 0): page0,
        (event.event_id, 1000): page1,
    }

    state = StateStore(settings.state_db_path)
    state.upsert_events([event], "2026-03-01T00:00:00+00:00")
    state.update_event_cursor(event.event_id, "2026-03-02T00:00:00+00:00", 100, backfill_complete=True)
    row = state.get_runtime_events("2025-10-01T00:00:00+00:00", "2026-03-02T00:00:00+00:00")[0]

    data_client = FakeDataClient(pages)
    discovery = FakeDiscoveryService([event])
    writer = CsvWriter(settings.csv_output_dir)
    service = CollectorService(settings, state, discovery, data_client, writer, logging.getLogger("test"))

    async def run_test() -> None:
        await writer.start()
        await service._poll_event(row)
        await writer.stop()

    try:
        asyncio.run(run_test())
    finally:
        asyncio.run(service.shutdown())

    offsets = [offset for (_, _, offset) in data_client.calls]
    assert 1000 in offsets


def test_restart_backfill_is_idempotent(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    event = _make_event()
    trades = [_build_trade(event.slug, 1700000001, 1), _build_trade(event.slug, 1700000002, 2)]
    pages = {(event.event_id, 0): trades}

    async def run_backfill_once() -> None:
        state = StateStore(settings.state_db_path)
        data_client = FakeDataClient(pages)
        discovery = FakeDiscoveryService([event])
        writer = CsvWriter(settings.csv_output_dir)
        service = CollectorService(settings, state, discovery, data_client, writer, logging.getLogger("test"))
        try:
            await service.backfill()
        finally:
            await service.shutdown()

    asyncio.run(run_backfill_once())
    first_count = _count_csv_rows(settings.csv_output_dir)
    asyncio.run(run_backfill_once())
    second_count = _count_csv_rows(settings.csv_output_dir)

    assert first_count == 2
    assert second_count == 2