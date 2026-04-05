from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class EventRecord:
    event_id: str
    slug: str
    title: str
    start_time_utc: str
    end_time_utc: str | None
    active: bool
    closed: bool

    @classmethod
    def from_api(cls, payload: dict[str, Any]) -> "EventRecord":
        return cls(
            event_id=str(payload.get("id")),
            slug=str(payload.get("slug", "")),
            title=str(payload.get("title", "")),
            start_time_utc=str(payload.get("startTime", "")),
            end_time_utc=payload.get("endDate"),
            active=bool(payload.get("active", False)),
            closed=bool(payload.get("closed", False)),
        )


@dataclass(frozen=True)
class TradeRecord:
    event_id: str
    event_slug: str
    event_title: str
    market_slug: str
    condition_id: str
    outcome: str
    side: str
    price: float
    size: float
    timestamp_unix: int
    transaction_hash: str
    asset: str

    @classmethod
    def from_api(cls, event: EventRecord, payload: dict[str, Any]) -> "TradeRecord":
        return cls(
            event_id=event.event_id,
            event_slug=event.slug,
            event_title=event.title,
            market_slug=str(payload.get("slug", "")),
            condition_id=str(payload.get("conditionId", "")),
            outcome=str(payload.get("outcome", "")),
            side=str(payload.get("side", "")),
            price=float(payload.get("price", 0.0)),
            size=float(payload.get("size", 0.0)),
            timestamp_unix=int(payload.get("timestamp", 0)),
            transaction_hash=str(payload.get("transactionHash", "")),
            asset=str(payload.get("asset", "")),
        )