from __future__ import annotations

import os
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator


class Settings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    poll_interval_seconds: int = Field(default=5, ge=1)
    discovery_interval_seconds: int = Field(default=600, ge=10)
    season_start_date: str = "auto"
    csv_output_dir: Path = Path("./data/csv")
    state_db_path: Path = Path("./data/state/collector_state.db")
    request_timeout_seconds: int = Field(default=10, ge=1)
    max_concurrency: int = Field(default=8, ge=1)
    api_base_gamma: str = "https://gamma-api.polymarket.com"
    api_base_data: str = "https://data-api.polymarket.com"

    @field_validator("season_start_date")
    @classmethod
    def validate_season_start_date(cls, value: str) -> str:
        if value == "auto":
            return value
        parts = value.split("-")
        if len(parts) != 3 or any(not part.isdigit() for part in parts):
            raise ValueError("SEASON_START_DATE must be 'auto' or YYYY-MM-DD")
        return value

    @classmethod
    def from_env(cls) -> "Settings":
        payload = {
            "poll_interval_seconds": os.getenv("POLL_INTERVAL_SECONDS", "5"),
            "discovery_interval_seconds": os.getenv("DISCOVERY_INTERVAL_SECONDS", "600"),
            "season_start_date": os.getenv("SEASON_START_DATE", "auto"),
            "csv_output_dir": os.getenv("CSV_OUTPUT_DIR", "./data/csv"),
            "state_db_path": os.getenv("STATE_DB_PATH", "./data/state/collector_state.db"),
            "request_timeout_seconds": os.getenv("REQUEST_TIMEOUT_SECONDS", "10"),
            "max_concurrency": os.getenv("MAX_CONCURRENCY", "8"),
            "api_base_gamma": os.getenv("API_BASE_GAMMA", "https://gamma-api.polymarket.com"),
            "api_base_data": os.getenv("API_BASE_DATA", "https://data-api.polymarket.com"),
        }
        try:
            return cls.model_validate(payload)
        except ValidationError as exc:
            raise SystemExit(f"Invalid configuration: {exc}") from exc