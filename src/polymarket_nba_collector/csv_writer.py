from __future__ import annotations

import asyncio
import csv
import os
from collections import defaultdict
from pathlib import Path
from time import monotonic
from typing import Any

from polymarket_nba_collector.constants import CSV_COLUMNS
from polymarket_nba_collector.utils import csv_file_for_iso_timestamp


class CsvWriter:
    def __init__(
        self,
        output_dir: Path,
        fsync_interval_seconds: float = 5.0,
        max_batch_size: int = 500,
    ):
        self._output_dir = Path(output_dir)
        self._output_dir.mkdir(parents=True, exist_ok=True)
        self._fsync_interval_seconds = fsync_interval_seconds
        self._max_batch_size = max_batch_size
        self._queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        self._task: asyncio.Task[None] | None = None
        self._files: dict[Path, tuple[Any, csv.DictWriter]] = {}
        self._last_fsync = monotonic()
        self.rows_written = 0

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="csv-writer")

    async def enqueue(self, row: dict[str, Any]) -> None:
        await self._queue.put(row)

    async def stop(self) -> None:
        await self._queue.put(None)
        if self._task is not None:
            await self._task
            self._task = None

    async def _run(self) -> None:
        try:
            while True:
                item = await self._queue.get()
                if item is None:
                    break

                batch = [item]
                while len(batch) < self._max_batch_size:
                    try:
                        next_item = self._queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break
                    if next_item is None:
                        await self._queue.put(None)
                        break
                    batch.append(next_item)

                self._write_batch(batch)
        finally:
            self._close_all()

    def _write_batch(self, rows: list[dict[str, Any]]) -> None:
        files_to_flush: set[Path] = set()
        grouped: dict[Path, list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            filename = csv_file_for_iso_timestamp(str(row["timestamp_utc"]))
            grouped[self._output_dir / filename].append(row)

        for path, path_rows in grouped.items():
            _, writer = self._ensure_writer(path)
            for row in path_rows:
                writer.writerow({column: row.get(column, "") for column in CSV_COLUMNS})
            files_to_flush.add(path)
            self.rows_written += len(path_rows)

        now = monotonic()
        for path in files_to_flush:
            fp, _ = self._files[path]
            fp.flush()
            if now - self._last_fsync >= self._fsync_interval_seconds:
                os.fsync(fp.fileno())
        if now - self._last_fsync >= self._fsync_interval_seconds:
            self._last_fsync = now

    def _ensure_writer(self, path: Path) -> tuple[Any, csv.DictWriter]:
        existing = self._files.get(path)
        if existing is not None:
            return existing

        path.parent.mkdir(parents=True, exist_ok=True)
        write_header = not path.exists() or path.stat().st_size == 0
        fp = path.open("a", newline="", encoding="utf-8")
        writer = csv.DictWriter(fp, fieldnames=CSV_COLUMNS)
        if write_header:
            writer.writeheader()
        self._files[path] = (fp, writer)
        return fp, writer

    def _close_all(self) -> None:
        for fp, _ in self._files.values():
            fp.flush()
            os.fsync(fp.fileno())
            fp.close()
        self._files.clear()