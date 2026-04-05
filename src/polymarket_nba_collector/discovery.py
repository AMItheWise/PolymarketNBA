from __future__ import annotations

import logging
from datetime import datetime

from polymarket_nba_collector.clients import GammaClient
from polymarket_nba_collector.constants import EVENT_PAGE_LIMIT, NBA_TAG_ID
from polymarket_nba_collector.models import EventRecord
from polymarket_nba_collector.utils import is_in_active_season, is_nba_game_event, iso_to_datetime_utc


class EventDiscoveryService:
    def __init__(self, gamma_client: GammaClient, logger: logging.Logger):
        self._gamma = gamma_client
        self._log = logger

    async def discover_backfill_events(
        self,
        season_start: datetime,
        now: datetime,
    ) -> list[EventRecord]:
        events = await self._discover_with_bounds(
            season_start=season_start,
            season_end=now,
            fallback_enabled=is_in_active_season(now, season_start),
        )
        return events

    async def discover_runtime_events(
        self,
        season_start: datetime,
        season_end: datetime,
        now: datetime,
    ) -> list[EventRecord]:
        events = await self._discover_with_bounds(
            season_start=season_start,
            season_end=season_end,
            fallback_enabled=is_in_active_season(now, season_start),
        )
        return events

    async def _discover_with_bounds(
        self,
        *,
        season_start: datetime,
        season_end: datetime,
        fallback_enabled: bool,
    ) -> list[EventRecord]:
        bounded = await self._fetch_paginated(
            start_date_min=season_start.isoformat().replace("+00:00", "Z"),
            start_date_max=season_end.isoformat().replace("+00:00", "Z"),
        )
        filtered = self._filter_events(bounded, season_start, season_end)
        if filtered:
            return filtered

        if not fallback_enabled:
            return filtered

        self._log.warning(
            "Bounded event discovery returned zero events. Falling back to unbounded fetch.",
            extra={
                "season_start": season_start.isoformat(),
                "season_end": season_end.isoformat(),
            },
        )
        fallback = await self._fetch_paginated(start_date_min=None, start_date_max=None)
        return self._filter_events(fallback, season_start, season_end)

    async def _fetch_paginated(
        self,
        *,
        start_date_min: str | None,
        start_date_max: str | None,
    ) -> list[dict[str, object]]:
        results: list[dict[str, object]] = []
        seen_ids: set[str] = set()
        offset = 0

        while True:
            page = await self._gamma.fetch_events_page(
                tag_id=NBA_TAG_ID,
                limit=EVENT_PAGE_LIMIT,
                offset=offset,
                start_date_min=start_date_min,
                start_date_max=start_date_max,
            )
            if not page:
                break

            new_items = 0
            for item in page:
                event_id = str(item.get("id"))
                if event_id in seen_ids:
                    continue
                seen_ids.add(event_id)
                results.append(item)
                new_items += 1

            if len(page) < EVENT_PAGE_LIMIT or new_items == 0:
                break

            offset += EVENT_PAGE_LIMIT
            if offset > 100_000:
                self._log.warning("Event pagination reached hard cap", extra={"offset": offset})
                break

        return results

    def _filter_events(
        self,
        payloads: list[dict[str, object]],
        season_start: datetime,
        season_end: datetime,
    ) -> list[EventRecord]:
        filtered: list[EventRecord] = []
        for payload in payloads:
            if not is_nba_game_event(payload):
                continue
            start_value = str(payload.get("startTime"))
            try:
                start_time = iso_to_datetime_utc(start_value)
            except ValueError:
                continue
            if not (season_start <= start_time <= season_end):
                continue
            filtered.append(EventRecord.from_api(payload))

        filtered.sort(key=lambda event: event.start_time_utc)
        return filtered