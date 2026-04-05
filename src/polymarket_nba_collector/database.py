from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Iterable

from polymarket_nba_collector.models import EventRecord


class StateStore:
    def __init__(self, db_path: Path):
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self._db_path)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._initialize_schema()

    def close(self) -> None:
        self._conn.close()

    def _initialize_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS events (
                event_id TEXT PRIMARY KEY,
                slug TEXT NOT NULL,
                title TEXT NOT NULL,
                start_time_utc TEXT,
                end_time_utc TEXT,
                active INTEGER NOT NULL,
                closed INTEGER NOT NULL,
                last_discovered_at_utc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS event_cursors (
                event_id TEXT PRIMARY KEY,
                last_seen_ts_unix INTEGER,
                updated_at_utc TEXT NOT NULL,
                backfill_complete INTEGER NOT NULL DEFAULT 0,
                FOREIGN KEY (event_id) REFERENCES events (event_id)
            );

            CREATE TABLE IF NOT EXISTS ingested_trade_ids (
                trade_uid TEXT PRIMARY KEY,
                event_id TEXT NOT NULL,
                timestamp_unix INTEGER NOT NULL,
                inserted_at_utc TEXT NOT NULL,
                FOREIGN KEY (event_id) REFERENCES events (event_id)
            );

            CREATE TABLE IF NOT EXISTS collector_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at_utc TEXT NOT NULL
            );
            """
        )
        self._conn.commit()

    def upsert_events(self, events: Iterable[EventRecord], discovered_at_utc: str) -> None:
        rows = [
            (
                event.event_id,
                event.slug,
                event.title,
                event.start_time_utc,
                event.end_time_utc,
                1 if event.active else 0,
                1 if event.closed else 0,
                discovered_at_utc,
            )
            for event in events
        ]
        if not rows:
            return

        self._conn.executemany(
            """
            INSERT INTO events (
                event_id, slug, title, start_time_utc, end_time_utc, active, closed, last_discovered_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(event_id) DO UPDATE SET
                slug = excluded.slug,
                title = excluded.title,
                start_time_utc = excluded.start_time_utc,
                end_time_utc = excluded.end_time_utc,
                active = excluded.active,
                closed = excluded.closed,
                last_discovered_at_utc = excluded.last_discovered_at_utc;
            """,
            rows,
        )

        cursor_rows = [(event.event_id, discovered_at_utc) for event in events]
        self._conn.executemany(
            """
            INSERT INTO event_cursors (event_id, last_seen_ts_unix, updated_at_utc, backfill_complete)
            VALUES (?, NULL, ?, 0)
            ON CONFLICT(event_id) DO NOTHING;
            """,
            cursor_rows,
        )
        self._conn.commit()

    def get_events_for_backfill(self, season_start_utc: str, now_utc: str) -> list[sqlite3.Row]:
        query = """
            SELECT e.*,
                   c.last_seen_ts_unix,
                   c.backfill_complete
            FROM events e
            LEFT JOIN event_cursors c ON c.event_id = e.event_id
            WHERE e.start_time_utc >= ? AND e.start_time_utc <= ?
            ORDER BY e.start_time_utc ASC;
        """
        return list(self._conn.execute(query, (season_start_utc, now_utc)).fetchall())

    def get_runtime_events(self, season_start_utc: str, now_utc: str) -> list[sqlite3.Row]:
        query = """
            SELECT e.*,
                   c.last_seen_ts_unix,
                   c.backfill_complete
            FROM events e
            LEFT JOIN event_cursors c ON c.event_id = e.event_id
            WHERE e.start_time_utc >= ?
              AND (
                    e.closed = 0
                    OR e.start_time_utc >= datetime(?, '-2 days')
              )
            ORDER BY e.start_time_utc ASC;
        """
        return list(self._conn.execute(query, (season_start_utc, now_utc)).fetchall())

    def get_event_cursor(self, event_id: str) -> int | None:
        row = self._conn.execute(
            "SELECT last_seen_ts_unix FROM event_cursors WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        if row is None:
            return None
        return row["last_seen_ts_unix"]

    def update_event_cursor(
        self,
        event_id: str,
        updated_at_utc: str,
        last_seen_ts_unix: int | None,
        backfill_complete: bool | None = None,
    ) -> None:
        if backfill_complete is None:
            self._conn.execute(
                """
                INSERT INTO event_cursors (event_id, last_seen_ts_unix, updated_at_utc, backfill_complete)
                VALUES (?, ?, ?, 0)
                ON CONFLICT(event_id) DO UPDATE SET
                    last_seen_ts_unix = excluded.last_seen_ts_unix,
                    updated_at_utc = excluded.updated_at_utc;
                """,
                (event_id, last_seen_ts_unix, updated_at_utc),
            )
        else:
            self._conn.execute(
                """
                INSERT INTO event_cursors (event_id, last_seen_ts_unix, updated_at_utc, backfill_complete)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(event_id) DO UPDATE SET
                    last_seen_ts_unix = excluded.last_seen_ts_unix,
                    updated_at_utc = excluded.updated_at_utc,
                    backfill_complete = excluded.backfill_complete;
                """,
                (event_id, last_seen_ts_unix, updated_at_utc, 1 if backfill_complete else 0),
            )
        self._conn.commit()

    def insert_trade_uid(self, trade_uid: str, event_id: str, timestamp_unix: int, inserted_at_utc: str) -> bool:
        cur = self._conn.execute(
            """
            INSERT OR IGNORE INTO ingested_trade_ids (trade_uid, event_id, timestamp_unix, inserted_at_utc)
            VALUES (?, ?, ?, ?);
            """,
            (trade_uid, event_id, timestamp_unix, inserted_at_utc),
        )
        self._conn.commit()
        return cur.rowcount > 0

    def set_meta(self, key: str, value: str, updated_at_utc: str) -> None:
        self._conn.execute(
            """
            INSERT INTO collector_meta (key, value, updated_at_utc)
            VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET
                value = excluded.value,
                updated_at_utc = excluded.updated_at_utc;
            """,
            (key, value, updated_at_utc),
        )
        self._conn.commit()

    def get_meta(self, key: str) -> str | None:
        row = self._conn.execute(
            "SELECT value FROM collector_meta WHERE key = ?",
            (key,),
        ).fetchone()
        if row is None:
            return None
        return str(row["value"])

    def get_status_snapshot(self) -> dict[str, int | str | None]:
        tracked_events = self._conn.execute("SELECT COUNT(*) AS c FROM events").fetchone()["c"]
        rows_written = self._conn.execute("SELECT COUNT(*) AS c FROM ingested_trade_ids").fetchone()["c"]
        latest_ts = self._conn.execute("SELECT MAX(timestamp_unix) AS ts FROM ingested_trade_ids").fetchone()["ts"]
        return {
            "tracked_event_count": int(tracked_events),
            "rows_written_total": int(rows_written),
            "latest_ingested_timestamp_unix": int(latest_ts) if latest_ts is not None else None,
            "last_successful_poll_utc": self.get_meta("last_successful_poll_utc"),
            "latest_api_timestamp_unix": self.get_meta("latest_api_timestamp_unix"),
        }