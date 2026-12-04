"""FastAPI service for high-concurrency async market ingestion, DLQ replay & telemetry."""

from __future__ import annotations

from pathlib import Path
from typing import List, Optional

from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

from .models import IngestEvent
from .pipeline import AsyncIngestionPipeline, benchmark_workers, build_synthetic_burst
from .storage import PipelineStore


class BurstRequest(BaseModel):
    n_events: int = Field(default=300, ge=10, le=5000)
    num_workers: int = Field(default=4, ge=1, le=16)
    poison_rate: float = Field(default=0.05, ge=0.0, le=0.5)
    rate_limit_per_sec: float = Field(default=5000.0, ge=50.0, le=50000.0)
    dedup: bool = True


class IngestBatchRequest(BaseModel):
    events: List[IngestEvent] = Field(..., min_length=1, max_length=1000)
    dedup: bool = True


class ReplayRequest(BaseModel):
    fix_poison: bool = True


class BenchmarkRequest(BaseModel):
    n_events: int = Field(default=300, ge=50, le=2000)


def create_app(db_path: str = ":memory:") -> FastAPI:
    """Create and configure the Async Market Pipeline FastAPI application."""
    app = FastAPI(title="async-market-pipeline", version="0.1.0")
    store = PipelineStore(db_path=db_path)
    pipeline = AsyncIngestionPipeline(store=store, num_workers=4, batch_size=25)
    dashboard_path = Path(__file__).resolve().parents[2] / "dashboard" / "index.html"

    @app.get("/", response_class=HTMLResponse)
    def serve_dashboard() -> str:
        if dashboard_path.exists():
            return dashboard_path.read_text(encoding="utf-8")
        return "<h1>async-market-pipeline API</h1>"

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok", "persisted": store.counts()}

    @app.get("/metrics")
    def metrics() -> dict:
        return pipeline.stats.snapshot(
            store=store,
            queue_depth=pipeline.current_queue_depth,
            workers=pipeline.num_workers,
        )

    @app.post("/api/ingest")
    async def ingest_batch(req: IngestBatchRequest) -> dict:
        return await pipeline.process_events(req.events, dedup=req.dedup)

    @app.post("/api/simulate-burst")
    async def simulate_burst(req: BurstRequest) -> dict:
        events = build_synthetic_burst(n_events=req.n_events, poison_rate=req.poison_rate)
        return await pipeline.process_events(
            events,
            num_workers=req.num_workers,
            rate_limit_per_sec=req.rate_limit_per_sec,
            dedup=req.dedup,
        )

    @app.post("/api/benchmark-workers")
    async def run_worker_benchmark(req: BenchmarkRequest) -> dict:
        return {"results": await benchmark_workers(n_events=req.n_events)}

    @app.get("/api/signals")
    def get_signals(
        limit: int = Query(default=20, ge=1, le=500),
        symbol: Optional[str] = Query(default=None),
    ) -> dict:
        return {"signals": [s.model_dump() for s in store.list_signals(limit=limit, symbol=symbol)]}

    @app.get("/api/dlq")
    def get_dlq(limit: int = Query(default=30, ge=1, le=500)) -> dict:
        return {"dead_letters": [d.model_dump() for d in store.list_dead_letters(limit=limit)]}

    @app.post("/api/dlq/replay")
    async def replay_dlq(req: ReplayRequest) -> dict:
        return await pipeline.replay_dlq(fix_poison=req.fix_poison)

    @app.post("/api/reset")
    def reset_pipeline() -> dict:
        store.clear_all()
        pipeline.reset_state()
        return {"status": "reset"}

    return app


app = create_app()
