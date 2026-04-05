from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import datetime, timedelta
from typing import Any

from polymarket_nba_collector.clients import DataClient
from polymarket_nba_collector.config import Settings
from polymarket_nba_collector.constants import TRADE_PAGE_LIMIT
from polymarket_nba_collector.csv_writer import CsvWriter
from polymarket_nba_collector.database import StateStore
from polymarket_nba_collector.discovery import EventDiscoveryService
from polymarket_nba_collector.models import EventRecord, TradeRecord
from polymarket_nba_collector.utils import (
    build_trade_uid,
    resolve_season_end,
    resolve_season_start,
    unix_to_iso_utc,
    utc_now,
)


def filter_trades_by_cursor(trades: list[TradeRecord], cursor: int | None) -> list[TradeRecord]:
    if cursor is None:
        return trades
    return [trade for trade in trades if trade.timestamp_unix >= cursor]


class CollectorService:
    def __init__(
        self,
        settings: Settings,
        state: StateStore,
        discovery: EventDiscoveryService,
        data_client: DataClient,
        writer: CsvWriter,
        logger: logging.Logger,
    ):
        self._settings = settings
        self._state = state
        self._discovery = discovery
        self._data = data_client
        self._writer = writer
        self._log = logger

        self._session_id: str | None = None
        self._session_rows_written = 0
        self._latest_api_timestamp_unix: int | None = None

    async def shutdown(self) -> None:
        await self._data.close()
        self._state.close()

    async def backfill(self) -> None:
        await self._writer.start()
        self._start_session()
        try:
            now = utc_now()
            season_start = resolve_season_start(now, self._settings.season_start_date)
            discovered = await self._discovery.discover_backfill_events(season_start=season_start, now=now)
            discovered_at = utc_now().isoformat()
            self._state.upsert_events(discovered, discovered_at)
            season_start_iso = season_start.isoformat()
            now_iso = now.isoformat()
            events = self._state.get_events_for_backfill(season_start_iso, now_iso)

            self._log.info(
                "Starting backfill",
                extra={
                    "season_start": season_start_iso,
                    "event_count": len(events),
                },
            )

            for row in events:
                await self._backfill_event(row)
                self._persist_session_progress()

            self._record_poll_metadata()
            self._log.info(
                "Backfill complete",
                extra={
                    "event_count": len(events),
                    "session_rows_written": self._session_rows_written,
                },
            )
        finally:
            self._end_session()
            await self._writer.stop()

    async def run(self, stop_event: asyncio.Event, skip_backfill: bool = False) -> None:
        if not skip_backfill:
            await self.backfill()

        await self._writer.start()
        self._start_session()
        try:
            now = utc_now()
            season_start = resolve_season_start(now, self._settings.season_start_date)
            season_end = resolve_season_end(season_start)

            next_discovery_at = utc_now()

            while not stop_event.is_set():
                cycle_start = utc_now()

                if cycle_start >= next_discovery_at:
                    discovered = await self._discovery.discover_runtime_events(
                        season_start=season_start,
                        season_end=season_end,
                        now=cycle_start,
                    )
                    self._state.upsert_events(discovered, cycle_start.isoformat())
                    next_discovery_at = cycle_start + timedelta(
                        seconds=self._settings.discovery_interval_seconds
                    )
                    self._log.info(
                        "Discovery refreshed",
                        extra={"event_count": len(discovered)},
                    )

                events = self._state.get_runtime_events(season_start.isoformat(), cycle_start.isoformat())
                tasks = [asyncio.create_task(self._poll_event(row)) for row in events]
                if tasks:
                    results = await asyncio.gather(*tasks, return_exceptions=True)
                    for result in results:
                        if isinstance(result, Exception):
                            self._log.exception("Event poll failed", exc_info=result)

                poll_time = utc_now().isoformat()
                self._state.set_meta("last_successful_poll_utc", poll_time, poll_time)
                self._record_poll_metadata()
                self._persist_session_progress()

                elapsed = (utc_now() - cycle_start).total_seconds()
                wait_seconds = max(0.0, self._settings.poll_interval_seconds - elapsed)
                if wait_seconds > 0:
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=wait_seconds)
                    except asyncio.TimeoutError:
                        pass
        finally:
            self._end_session()
            await self._writer.stop()

    async def _backfill_event(self, row: Any) -> None:
        event = self._event_from_row(row)
        trades = await self._fetch_all_trades(event.event_id)
        trade_records = [TradeRecord.from_api(event, payload) for payload in trades]
        trade_records.sort(key=lambda trade: (trade.timestamp_unix, trade.transaction_hash))

        inserted_count, max_ts = await self._ingest_trades(event, trade_records)
        now_iso = utc_now().isoformat()
        current_cursor = row["last_seen_ts_unix"]
        final_cursor = max(filter(lambda x: x is not None, [current_cursor, max_ts]), default=current_cursor)
        self._state.update_event_cursor(
            event_id=event.event_id,
            updated_at_utc=now_iso,
            last_seen_ts_unix=final_cursor,
            backfill_complete=True,
        )

        self._log.info(
            "Backfilled event",
            extra={
                "event_id": event.event_id,
                "event_slug": event.slug,
                "trade_count": len(trade_records),
                "inserted_count": inserted_count,
                "last_seen_ts_unix": final_cursor,
            },
        )

    async def _fetch_all_trades(self, event_id: str) -> list[dict[str, Any]]:
        offset = 0
        pages_fetched = 0
        all_trades: list[dict[str, Any]] = []
        while True:
            page = await self._data.fetch_trades_page(
                event_id=event_id,
                limit=TRADE_PAGE_LIMIT,
                offset=offset,
            )
            if not page:
                break
            all_trades.extend(page)
            self._capture_latest_api_timestamp(page)

            if len(page) < TRADE_PAGE_LIMIT:
                break
            offset += TRADE_PAGE_LIMIT
            pages_fetched += 1
            if pages_fetched >= 10_000:
                self._log.warning(
                    "Backfill pagination safety cap reached",
                    extra={"event_id": event_id, "offset": offset},
                )
                break
        return all_trades

    async def _poll_event(self, row: Any) -> None:
        event = self._event_from_row(row)
        cursor = row["last_seen_ts_unix"]

        pages: list[list[dict[str, Any]]] = []
        page0 = await self._data.fetch_trades_page(
            event_id=event.event_id,
            limit=TRADE_PAGE_LIMIT,
            offset=0,
        )
        if not page0:
            return

        pages.append(page0)
        self._capture_latest_api_timestamp(page0)

        should_fetch_more = False
        if len(page0) == TRADE_PAGE_LIMIT:
            oldest_page0 = min(int(item.get("timestamp", 0)) for item in page0)
            should_fetch_more = cursor is None or oldest_page0 >= int(cursor)

        if should_fetch_more:
            offset = TRADE_PAGE_LIMIT
            pages_fetched = 0
            while True:
                page = await self._data.fetch_trades_page(
                    event_id=event.event_id,
                    limit=TRADE_PAGE_LIMIT,
                    offset=offset,
                )
                if not page:
                    break
                pages.append(page)
                self._capture_latest_api_timestamp(page)

                oldest = min(int(item.get("timestamp", 0)) for item in page)
                if cursor is not None and oldest < int(cursor):
                    break
                if len(page) < TRADE_PAGE_LIMIT:
                    break
                offset += TRADE_PAGE_LIMIT
                pages_fetched += 1
                if pages_fetched >= 10_000:
                    self._log.warning(
                        "Overflow pagination safety cap reached",
                        extra={"event_id": event.event_id, "offset": offset},
                    )
                    break

        flattened = [item for page in pages for item in page]
        records = [TradeRecord.from_api(event, payload) for payload in flattened]
        records = filter_trades_by_cursor(records, int(cursor) if cursor is not None else None)
        records.sort(key=lambda trade: (trade.timestamp_unix, trade.transaction_hash))

        inserted_count, max_ts = await self._ingest_trades(event, records)
        if max_ts is None:
            return

        now_iso = utc_now().isoformat()
        current_cursor = int(cursor) if cursor is not None else None
        next_cursor = max(filter(lambda x: x is not None, [current_cursor, max_ts]))
        self._state.update_event_cursor(
            event_id=event.event_id,
            updated_at_utc=now_iso,
            last_seen_ts_unix=next_cursor,
            backfill_complete=bool(row["backfill_complete"]),
        )

        if inserted_count > 0:
            self._log.info(
                "Polled event with new trades",
                extra={
                    "event_id": event.event_id,
                    "event_slug": event.slug,
                    "inserted_count": inserted_count,
                    "cursor": next_cursor,
                },
            )

    async def _ingest_trades(
        self,
        event: EventRecord,
        trades: list[TradeRecord],
    ) -> tuple[int, int | None]:
        inserted_count = 0
        max_ts: int | None = None

        for trade in trades:
            trade_uid = build_trade_uid(trade)
            ingested_at_utc = utc_now().isoformat()
            was_inserted = self._state.insert_trade_uid(
                trade_uid=trade_uid,
                event_id=event.event_id,
                timestamp_unix=trade.timestamp_unix,
                inserted_at_utc=ingested_at_utc,
            )
            max_ts = trade.timestamp_unix if max_ts is None else max(max_ts, trade.timestamp_unix)
            if not was_inserted:
                continue

            row = {
                "trade_uid": trade_uid,
                "event_id": trade.event_id,
                "event_slug": trade.event_slug,
                "event_title": trade.event_title,
                "market_slug": trade.market_slug,
                "condition_id": trade.condition_id,
                "outcome": trade.outcome,
                "side": trade.side,
                "price": trade.price,
                "size": trade.size,
                "timestamp_unix": trade.timestamp_unix,
                "timestamp_utc": unix_to_iso_utc(trade.timestamp_unix),
                "transaction_hash": trade.transaction_hash,
                "asset": trade.asset,
                "ingested_at_utc": ingested_at_utc,
            }
            await self._writer.enqueue(row)
            inserted_count += 1
            self._session_rows_written += 1

        return inserted_count, max_ts

    def _capture_latest_api_timestamp(self, page: list[dict[str, Any]]) -> None:
        for item in page:
            ts = int(item.get("timestamp", 0))
            if ts <= 0:
                continue
            if self._latest_api_timestamp_unix is None:
                self._latest_api_timestamp_unix = ts
            else:
                self._latest_api_timestamp_unix = max(self._latest_api_timestamp_unix, ts)

    def _record_poll_metadata(self) -> None:
        if self._latest_api_timestamp_unix is None:
            return
        now_iso = utc_now().isoformat()
        self._state.set_meta("latest_api_timestamp_unix", str(self._latest_api_timestamp_unix), now_iso)

    def _event_from_row(self, row: Any) -> EventRecord:
        return EventRecord(
            event_id=str(row["event_id"]),
            slug=str(row["slug"]),
            title=str(row["title"]),
            start_time_utc=str(row["start_time_utc"]),
            end_time_utc=row["end_time_utc"],
            active=bool(row["active"]),
            closed=bool(row["closed"]),
        )

    def _start_session(self) -> None:
        self._session_rows_written = 0
        self._session_id = uuid.uuid4().hex
        now_iso = utc_now().isoformat()
        self._state.set_meta("active_session_id", self._session_id, now_iso)
        self._state.set_meta("active_session_started_utc", now_iso, now_iso)
        self._state.set_meta("active_session_rows_written", str(self._session_rows_written), now_iso)

    def _persist_session_progress(self) -> None:
        if self._session_id is None:
            return
        now_iso = utc_now().isoformat()
        self._state.set_meta("active_session_rows_written", str(self._session_rows_written), now_iso)

    def _end_session(self) -> None:
        now_iso = utc_now().isoformat()
        if self._session_id is not None:
            self._state.set_meta("last_session_id", self._session_id, now_iso)
        self._state.set_meta("last_session_rows_written", str(self._session_rows_written), now_iso)
        self._state.set_meta("active_session_id", "", now_iso)
        self._state.set_meta("active_session_rows_written", "0", now_iso)
        self._session_id = None
