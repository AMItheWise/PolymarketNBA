from __future__ import annotations

import argparse
import asyncio
import json
import logging
import signal
import sys
from datetime import datetime, timezone

from polymarket_nba_collector.clients import DataClient, GammaClient
from polymarket_nba_collector.collector import CollectorService
from polymarket_nba_collector.config import Settings
from polymarket_nba_collector.csv_writer import CsvWriter
from polymarket_nba_collector.database import StateStore
from polymarket_nba_collector.discovery import EventDiscoveryService
from polymarket_nba_collector.logging_utils import configure_logging


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="polymarket_nba_collector")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("backfill")
    run_parser = sub.add_parser("run")
    run_parser.add_argument("--skip-backfill", action="store_true")
    sub.add_parser("status")
    return parser


async def _run_backfill(settings: Settings) -> None:
    logger = logging.getLogger("collector")
    state = StateStore(settings.state_db_path)
    gamma = GammaClient(
        base_url=settings.api_base_gamma,
        timeout_seconds=settings.request_timeout_seconds,
        max_concurrency=settings.max_concurrency,
    )
    data = DataClient(
        base_url=settings.api_base_data,
        timeout_seconds=settings.request_timeout_seconds,
        max_concurrency=settings.max_concurrency,
    )
    discovery = EventDiscoveryService(gamma_client=gamma, logger=logging.getLogger("discovery"))
    writer = CsvWriter(settings.csv_output_dir)
    service = CollectorService(settings, state, discovery, data, writer, logger)

    try:
        await service.backfill()
    finally:
        await gamma.close()
        await service.shutdown()


async def _run_live(settings: Settings, skip_backfill: bool) -> None:
    logger = logging.getLogger("collector")
    state = StateStore(settings.state_db_path)
    gamma = GammaClient(
        base_url=settings.api_base_gamma,
        timeout_seconds=settings.request_timeout_seconds,
        max_concurrency=settings.max_concurrency,
    )
    data = DataClient(
        base_url=settings.api_base_data,
        timeout_seconds=settings.request_timeout_seconds,
        max_concurrency=settings.max_concurrency,
    )
    discovery = EventDiscoveryService(gamma_client=gamma, logger=logging.getLogger("discovery"))
    writer = CsvWriter(settings.csv_output_dir)
    service = CollectorService(settings, state, discovery, data, writer, logger)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    try:
        await service.run(stop_event=stop_event, skip_backfill=skip_backfill)
    finally:
        await gamma.close()
        await service.shutdown()


def _show_status(settings: Settings) -> None:
    state = StateStore(settings.state_db_path)
    try:
        snapshot = state.get_status_snapshot()
        active_session_id = state.get_meta("active_session_id")
        active_session_rows_written = state.get_meta("active_session_rows_written")
        active_session_started_utc = state.get_meta("active_session_started_utc")
        last_session_rows_written = state.get_meta("last_session_rows_written")
    finally:
        state.close()

    now_unix = int(datetime.now(timezone.utc).timestamp())
    latest_api_ts = snapshot.get("latest_api_timestamp_unix")
    lag_seconds = None
    if latest_api_ts not in (None, ""):
        try:
            lag_seconds = max(0, now_unix - int(str(latest_api_ts)))
        except ValueError:
            lag_seconds = None

    output = {
        "last_successful_poll_utc": snapshot.get("last_successful_poll_utc"),
        "tracked_event_count": snapshot.get("tracked_event_count"),
        "rows_written_total": snapshot.get("rows_written_total"),
        "latest_ingested_timestamp_unix": snapshot.get("latest_ingested_timestamp_unix"),
        "latest_api_timestamp_unix": snapshot.get("latest_api_timestamp_unix"),
        "lag_seconds_from_latest_api": lag_seconds,
        "active_session_id": active_session_id,
        "active_session_rows_written": active_session_rows_written,
        "active_session_started_utc": active_session_started_utc,
        "last_session_rows_written": last_session_rows_written,
    }

    print(json.dumps(output, indent=2))


def main(argv: list[str] | None = None) -> None:
    configure_logging()
    parser = build_parser()
    args = parser.parse_args(argv)
    settings = Settings.from_env()

    try:
        if args.command == "backfill":
            asyncio.run(_run_backfill(settings))
        elif args.command == "run":
            asyncio.run(_run_live(settings, skip_backfill=args.skip_backfill))
        elif args.command == "status":
            _show_status(settings)
        else:
            parser.print_help()
            raise SystemExit(2)
    except KeyboardInterrupt:
        logging.getLogger("collector").info("Interrupted by user")
        sys.exit(130)
