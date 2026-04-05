from __future__ import annotations

from polymarket_nba_collector.collector import filter_trades_by_cursor
from polymarket_nba_collector.models import TradeRecord
from polymarket_nba_collector.utils import (
    build_trade_uid,
    csv_file_for_iso_timestamp,
    is_nba_game_event,
    unix_to_iso_utc,
)


def _trade(timestamp: int, tx: str) -> TradeRecord:
    return TradeRecord(
        event_id="1",
        event_slug="nba-lal-bos-2026-01-01",
        event_title="Lakers vs Celtics",
        market_slug="nba-lal-bos-2026-01-01",
        condition_id="cond-1",
        outcome="Yes",
        side="BUY",
        price=0.5,
        size=10.0,
        timestamp_unix=timestamp,
        transaction_hash=tx,
        asset="asset-1",
    )


def test_event_filter_includes_game_slug_and_start_time() -> None:
    payload = {
        "slug": "nba-lal-bos-2026-01-01",
        "startTime": "2026-01-01T20:00:00Z",
    }
    assert is_nba_game_event(payload) is True


def test_event_filter_excludes_non_game_markets() -> None:
    payload = {
        "slug": "2026-nba-champion",
        "startTime": None,
    }
    assert is_nba_game_event(payload) is False


def test_trade_uid_is_deterministic() -> None:
    trade = _trade(1700000000, "0xabc")
    first = build_trade_uid(trade)
    second = build_trade_uid(trade)
    assert first == second


def test_unix_to_iso_utc() -> None:
    assert unix_to_iso_utc(0) == "1970-01-01T00:00:00+00:00"


def test_cursor_filter_includes_equal_timestamps() -> None:
    trades = [_trade(100, "0x1"), _trade(101, "0x2"), _trade(99, "0x3")]
    filtered = filter_trades_by_cursor(trades, 100)
    assert [t.timestamp_unix for t in filtered] == [100, 101]


def test_csv_file_rotation_path_by_utc_day() -> None:
    assert csv_file_for_iso_timestamp("2026-03-02T21:30:00+00:00") == "nba_trades_2026-03-02.csv"