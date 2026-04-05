from __future__ import annotations

import hashlib
import re
from datetime import date, datetime, timedelta, timezone

from polymarket_nba_collector.models import TradeRecord

NBA_GAME_SLUG_RE = re.compile(r"^nba-[a-z0-9]+-[a-z0-9]+-\d{4}-\d{2}-\d{2}$")


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def unix_to_iso_utc(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).replace(microsecond=0).isoformat()


def iso_to_datetime_utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def is_nba_game_slug(slug: str) -> bool:
    return bool(NBA_GAME_SLUG_RE.match(slug or ""))


def is_nba_game_event(event: dict[str, object]) -> bool:
    slug = str(event.get("slug", ""))
    start_time = event.get("startTime")
    return bool(start_time) and is_nba_game_slug(slug)


def resolve_season_start(reference: datetime, configured: str) -> datetime:
    if configured != "auto":
        parsed = date.fromisoformat(configured)
        return datetime(parsed.year, parsed.month, parsed.day, tzinfo=timezone.utc)

    if reference.month >= 10:
        year = reference.year
    else:
        year = reference.year - 1
    return datetime(year, 10, 1, tzinfo=timezone.utc)


def resolve_season_end(season_start: datetime) -> datetime:
    return season_start + timedelta(days=365)


def is_in_active_season(reference: datetime, season_start: datetime) -> bool:
    return season_start <= reference <= resolve_season_end(season_start)


def build_trade_uid(trade: TradeRecord) -> str:
    payload = "|".join(
        [
            trade.event_id,
            trade.condition_id,
            trade.transaction_hash,
            str(trade.timestamp_unix),
            str(trade.price),
            str(trade.size),
            trade.side,
            trade.asset,
        ]
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def csv_file_for_iso_timestamp(timestamp_utc: str) -> str:
    day = timestamp_utc[:10]
    return f"nba_trades_{day}.csv"