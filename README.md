# async-market-pipeline

High-concurrency **Asyncio Market Tick & Financial News Ingestion Pipeline** with bounded queues, token-bucket rate limiting, exponential backoff retries, Dead-Letter Queue (DLQ) replay, SQLite WAL batch persistence, and real-time telemetry.

## Architecture

- **Bounded Producer-Consumer (`pipeline.py`)**: `asyncio.Queue` backpressure + configurable worker pool + `TokenBucketLimiter`.
- **Resilience & DLQ (`pipeline.py`, `storage.py`)**: Transient upstream failures retry with exponential backoff; malformed/poison events isolate into `dead_letters` for 1-click repair and replay (`/api/dlq/replay`).
- **SQLite WAL Batch Persistence (`storage.py`)**: Batched `executemany()` writes under `PRAGMA journal_mode=WAL` with thread-safe locking.
- **FastAPI & Monitor Dashboard (`api.py`, `dashboard/index.html`)**: Burst stress simulator, live event injector, DLQ inspector, P50/P95 latency metrics (`/metrics`), `EN / 繁中` bilingual UI, Light/Dark themes, and interactive architecture flowchart.

## Quickstart

```bash
pip install -r requirements.txt
pytest -v
uvicorn async_market_pipeline.api:app --app-dir src --reload
```

### Docker

```bash
docker build -t async-market-pipeline .
docker run -p 8000:8000 async-market-pipeline
```
