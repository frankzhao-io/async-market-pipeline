"""Typed event schemas for market ticks, news events, processed signals, and DLQ records."""

from __future__ import annotations

from typing import Any, Dict, Literal, Optional
from pydantic import BaseModel, Field


class IngestEvent(BaseModel):
    """Incoming raw market tick or financial news event."""

    event_id: str = Field(..., min_length=1)
    event_type: Literal["tick", "news"]
    symbol: str = Field(..., min_length=1)
    timestamp: str
    price: Optional[float] = None
    volume: Optional[int] = None
    headline: Optional[str] = None
    simulate_transient_failures: int = Field(default=0, ge=0, le=5)


class ProcessedSignal(BaseModel):
    """Normalized signal persisted after validation and enrichment."""

    event_id: str
    event_type: str
    symbol: str
    timestamp: str
    signal_score: float
    summary: str
    latency_ms: float


class DeadLetterRecord(BaseModel):
    """Failed event captured in the Dead-Letter Queue for inspection and replay."""

    id: int
    event_id: str
    payload: Dict[str, Any]
    error: str
    attempts: int
    created_at: str
