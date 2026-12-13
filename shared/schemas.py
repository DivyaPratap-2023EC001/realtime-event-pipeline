from datetime import datetime, timezone
from uuid import uuid4
from pydantic import BaseModel, Field


class TelemetryEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    device_id: str = Field(..., min_length=1, max_length=64)
    ts: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    cpu_pct: float = Field(..., ge=0.0, le=100.0)
    memory_pct: float = Field(..., ge=0.0, le=100.0)
    latency_ms: float = Field(..., ge=0.0)
    error_rate: float = Field(..., ge=0.0, le=1.0)
    tx_volume: int = Field(..., ge=0)


class EventBatch(BaseModel):
    events: list[TelemetryEvent] = Field(..., min_length=1, max_length=500)