# Polymarket NBA Trade Collector

Production-style Python scraper that discovers NBA markets on Polymarket, backfills historical trades, and continuously ingests new trades into daily UTC CSV partitions.

This repository is built to showcase scraping/data-engineering skills with:
- resilient HTTP collection and retries
- cursor-based incremental ingestion
- idempotent deduplication across restarts
- stateful pipeline design using SQLite
- test coverage for key ingestion behaviors

## What It Does

The collector runs in two phases:
1. Backfill: discovers relevant NBA events and ingests historical trades.
2. Live polling: keeps pulling fresh trades on a short interval.

All trades are written to day-partitioned CSV files:
- `data/csv/nba_trades_YYYY-MM-DD.csv`

Pipeline state is persisted in SQLite:
- `data/state/collector_state.db`

## Architecture

Core flow:
1. Discover NBA events from Polymarket Gamma API (`/events`, NBA tag filtering).
2. Fetch trades for each event from Data API (`/trades`) with pagination.
3. Generate a deterministic `trade_uid`.
4. Insert `trade_uid` into SQLite with `INSERT OR IGNORE` to deduplicate.
5. Write only newly seen trades to CSV via an async batched writer.
6. Update event cursor (`last_seen_ts_unix`) and collector metadata.

Main modules:
- `src/polymarket_nba_collector/discovery.py`: event discovery and filtering.
- `src/polymarket_nba_collector/clients.py`: async HTTP clients with retry/backoff.
- `src/polymarket_nba_collector/collector.py`: orchestration for backfill + live mode.
- `src/polymarket_nba_collector/database.py`: SQLite state store.
- `src/polymarket_nba_collector/csv_writer.py`: batched async CSV writing.
- `src/polymarket_nba_collector/cli.py`: CLI entrypoint.

## Data Schema (CSV)

Columns:
- `trade_uid`
- `event_id`
- `event_slug`
- `event_title`
- `market_slug`
- `condition_id`
- `outcome`
- `side`
- `price`
- `size`
- `timestamp_unix`
- `timestamp_utc`
- `transaction_hash`
- `asset`
- `ingested_at_utc`

## Local Setup

### Requirements
- Python `3.10+`

### Install

```bash
python -m pip install -e .[dev]
```

### (Optional) Environment File

```bash
cp .env.example .env
```

Then set variables in your shell or process manager.

## Usage

Backfill only:

```bash
python -m polymarket_nba_collector backfill
```

Continuous run (includes backfill first):

```bash
python -m polymarket_nba_collector run
```

Continuous run without backfill:

```bash
python -m polymarket_nba_collector run --skip-backfill
```

Status snapshot:

```bash
python -m polymarket_nba_collector status
```

## Configuration

Environment variables:
- `POLL_INTERVAL_SECONDS` default: `5`
- `DISCOVERY_INTERVAL_SECONDS` default: `600`
- `SEASON_START_DATE` default: `auto` (`YYYY-MM-DD` or `auto`)
- `CSV_OUTPUT_DIR` default: `./data/csv`
- `STATE_DB_PATH` default: `./data/state/collector_state.db`
- `REQUEST_TIMEOUT_SECONDS` default: `10`
- `MAX_CONCURRENCY` default: `8`
- `API_BASE_GAMMA` default: `https://gamma-api.polymarket.com`
- `API_BASE_DATA` default: `https://data-api.polymarket.com`

## Reliability Features

- Exponential retry with jitter on network/timeouts and retryable HTTP statuses.
- Concurrency control via semaphore and lightweight request pacing.
- Pagination safeguards to avoid infinite loops.
- Idempotent ingestion through unique `trade_uid` in SQLite.
- Restart-safe cursor/state persistence.

## Testing

Run tests:

```bash
pytest -q
```

Current test suite covers:
- backfill pagination behavior
- deduplication on repeated polls
- overflow pagination path
- restart idempotency

## Repository Structure

```text
.
|-- src/polymarket_nba_collector/
|-- tests/
|-- data/
|   |-- csv/
|   `-- state/
|-- pyproject.toml
|-- .env.example
`-- README.md
```

## Notes

- Generated runtime data (`data/csv/*`, `data/state/*.db`) is intentionally git-ignored.
- The included tracked placeholders (`.gitkeep`) preserve directory structure for first clone.
- APIs used:
  - `https://gamma-api.polymarket.com`
  - `https://data-api.polymarket.com`

## License

MIT. See `LICENSE`.
