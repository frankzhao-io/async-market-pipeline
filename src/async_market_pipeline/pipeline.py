"""High-concurrency asyncio ingestion pipeline with rate limiting, retries, batching & DLQ."""

from __future__ import annotations

import asyncio
import random
import time
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional

from .models import IngestEvent, ProcessedSignal
from .storage import PipelineStore

POS_WORDS = ("beats", "surges", "raises", "upgrades", "record", "strong", "growth")
NEG_WORDS = ("misses", "cuts", "warns", "downgrade", "probe", "bottleneck", "loss")
SYMBOLS = ["NVDA", "TSM", "AAPL", "MSFT", "AMD", "GOOGL", "META", "AMZN", "JPM", "LLY"]


class TokenBucketLimiter:
    """Asyncio-safe token-bucket rate limiter (events/sec)."""

    def __init__(self, rate_per_sec: float, capacity: Optional[float] = None) -> None:
        self.rate = max(1.0, float(rate_per_sec))
        self.capacity = float(capacity) if capacity is not None else max(10.0, self.rate * 0.25)
        self.tokens = self.capacity
        self.updated_at = time.monotonic()
        self._lock: Optional[asyncio.Lock] = None

    async def acquire(self) -> None:
        if self._lock is None:
            self._lock = asyncio.Lock()
        while True:
            async with self._lock:
                now = time.monotonic()
                elapsed = now - self.updated_at
                self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
                self.updated_at = now
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return
                wait_s = (1.0 - self.tokens) / self.rate
            await asyncio.sleep(min(wait_s, 0.05))


def _score_text(text: str) -> float:
    low = text.lower()
    score = 0.0
    for w in POS_WORDS:
        if w in low:
            score += 0.35
    for w in NEG_WORDS:
        if w in low:
            score -= 0.35
    return round(max(-1.0, min(1.0, score)), 4)


@dataclass
class PipelineStats:
    """Bounded runtime telemetry for the async pipeline."""

    ingested_total: int = 0
    succeeded_total: int = 0
    retried_total: int = 0
    dlq_total: int = 0
    deduplicated_total: int = 0
    batches_flushed: int = 0
    last_throughput_eps: float = 0.0
    spike_threshold_ms: float = 25.0
    latency_spikes_total: int = 0
    peak_queue_depth: int = 0
    latencies_ms: Deque[float] = field(default_factory=lambda: deque(maxlen=500))
    burst_history: Deque[Dict[str, float]] = field(default_factory=lambda: deque(maxlen=30))

    def snapshot(self, store: PipelineStore, queue_depth: int, workers: int) -> Dict:
        lats = sorted(self.latencies_ms)
        p50 = lats[int(0.50 * (len(lats) - 1))] if lats else 0.0
        p95 = lats[int(0.95 * (len(lats) - 1))] if lats else 0.0
        p99 = lats[int(0.99 * (len(lats) - 1))] if lats else 0.0
        spike_rate = (self.latency_spikes_total / self.succeeded_total) * 100.0 if self.succeeded_total > 0 else 0.0
        return {
            "ingested_total": self.ingested_total,
            "succeeded_total": self.succeeded_total,
            "retried_total": self.retried_total,
            "dlq_total": self.dlq_total,
            "deduplicated_total": self.deduplicated_total,
            "batches_flushed": self.batches_flushed,
            "last_throughput_eps": round(self.last_throughput_eps, 1),
            "p50_latency_ms": round(p50, 3),
            "p95_latency_ms": round(p95, 3),
            "p99_latency_ms": round(p99, 3),
            "spike_threshold_ms": self.spike_threshold_ms,
            "latency_spikes_total": self.latency_spikes_total,
            "spike_rate_pct": round(spike_rate, 2),
            "peak_queue_depth": self.peak_queue_depth,
            "queue_depth": queue_depth,
            "workers": workers,
            "persisted": store.counts(),
            "burst_history": list(self.burst_history),
        }


class AsyncIngestionPipeline:
    """Producer-consumer asyncio pipeline with bounded queue, retries, batching, and DLQ."""

    def __init__(
        self,
        store: PipelineStore,
        num_workers: int = 4,
        batch_size: int = 25,
        max_retries: int = 2,
        rate_limit_per_sec: float = 5000.0,
        retry_base_delay_s: float = 0.005,
        spike_threshold_ms: float = 25.0,
    ) -> None:
        self.store = store
        self.num_workers = max(1, num_workers)
        self.batch_size = max(1, batch_size)
        self.max_retries = max(0, max_retries)
        self.rate_limit_per_sec = rate_limit_per_sec
        self.retry_base_delay_s = retry_base_delay_s
        self.limiter = TokenBucketLimiter(rate_limit_per_sec)
        self.stats = PipelineStats(spike_threshold_ms=max(0.1, float(spike_threshold_ms)))
        self._transient_tracker: Dict[str, int] = {}
        self._seen_ids: "OrderedDict[str, None]" = OrderedDict()
        self._active_queue: Optional[asyncio.Queue] = None

    @property
    def current_queue_depth(self) -> int:
        """Return current in-flight queue depth if a burst is running."""
        return self._active_queue.qsize() if self._active_queue is not None else 0

    def reset_state(self) -> None:
        """Reset runtime telemetry and transient retry tracking."""
        self.stats = PipelineStats()
        self._transient_tracker.clear()
        self._seen_ids.clear()

    def _transform(self, ev: IngestEvent, enqueued_at: float) -> ProcessedSignal:
        # Validate domain invariants (poison events fail deterministically)
        if ev.event_type == "tick":
            if ev.price is None or ev.price <= 0:
                raise ValueError(f"Invalid tick price for {ev.symbol}: {ev.price}")
            score = round(min(1.0, max(-1.0, ((ev.price % 10.0) - 5.0) / 5.0)), 4)
            summary = f"Tick {ev.symbol} @ {ev.price:.2f} (vol={ev.volume or 0})"
        else:
            if not ev.headline or not ev.headline.strip():
                raise ValueError(f"Empty news headline for {ev.symbol}")
            score = _score_text(ev.headline)
            summary = ev.headline[:80]

        # Simulate transient failure if requested (e.g. flaky upstream)
        seen = self._transient_tracker.get(ev.event_id, 0)
        if seen < ev.simulate_transient_failures:
            self._transient_tracker[ev.event_id] = seen + 1
            raise RuntimeError(f"Simulated transient upstream error ({seen + 1}/{ev.simulate_transient_failures})")
        self._transient_tracker.pop(ev.event_id, None)

        lat_ms = (time.perf_counter() - enqueued_at) * 1000.0
        return ProcessedSignal(
            event_id=ev.event_id,
            event_type=ev.event_type,
            symbol=ev.symbol,
            timestamp=ev.timestamp,
            signal_score=score,
            summary=summary,
            latency_ms=round(lat_ms, 3),
        )

    async def process_events(
        self,
        events: List[IngestEvent],
        num_workers: Optional[int] = None,
        rate_limit_per_sec: Optional[float] = None,
        dedup: bool = True,
    ) -> Dict:
        """Process a burst of events concurrently through bounded queue, workers, and batch flusher."""
        workers_n = max(1, num_workers or self.num_workers)
        if rate_limit_per_sec is not None:
            self.limiter = TokenBucketLimiter(rate_limit_per_sec)

        queue: asyncio.Queue = asyncio.Queue(maxsize=max(64, self.batch_size * 4))
        self._active_queue = queue
        batch_lock = asyncio.Lock()
        pending_batch: List[ProcessedSignal] = []

        t0 = time.perf_counter()
        burst_ok = 0
        burst_dlq = 0
        burst_retries = 0
        burst_dedup = 0

        async def flush_pending(force: bool = False) -> None:
            nonlocal pending_batch
            async with batch_lock:
                if pending_batch and (force or len(pending_batch) >= self.batch_size):
                    to_write = pending_batch
                    pending_batch = []
                    self.store.insert_signals_batch(to_write)
                    self.stats.batches_flushed += 1

        async def worker() -> None:
            nonlocal burst_ok, burst_dlq, burst_retries
            while True:
                item = await queue.get()
                if item is None:
                    queue.task_done()
                    break
                ev, enqueued_at = item
                attempts = 0
                while True:
                    attempts += 1
                    try:
                        await self.limiter.acquire()
                        sig = self._transform(ev, enqueued_at)
                        async with batch_lock:
                            pending_batch.append(sig)
                            should_flush = len(pending_batch) >= self.batch_size
                        if should_flush:
                            await flush_pending(force=False)
                        self.stats.succeeded_total += 1
                        self.stats.latencies_ms.append(sig.latency_ms)
                        if sig.latency_ms > self.stats.spike_threshold_ms:
                            self.stats.latency_spikes_total += 1
                        burst_ok += 1
                        break
                    except Exception as exc:
                        if attempts <= self.max_retries and isinstance(exc, RuntimeError):
                            self.stats.retried_total += 1
                            burst_retries += 1
                            await asyncio.sleep(self.retry_base_delay_s * (2 ** (attempts - 1)))
                            continue
                        self._transient_tracker.pop(ev.event_id, None)
                        self.store.insert_dead_letter(ev.event_id, ev.model_dump(), str(exc), attempts)
                        self.stats.dlq_total += 1
                        burst_dlq += 1
                        break
                queue.task_done()

        worker_tasks = [asyncio.create_task(worker()) for _ in range(workers_n)]

        try:
            for ev in events:
                self.stats.ingested_total += 1
                if dedup and ev.event_id in self._seen_ids:
                    self.stats.deduplicated_total += 1
                    burst_dedup += 1
                    continue
                if dedup:
                    self._seen_ids[ev.event_id] = None
                    if len(self._seen_ids) > 10000:
                        self._seen_ids.popitem(last=False)
                await queue.put((ev, time.perf_counter()))
                self.stats.peak_queue_depth = max(self.stats.peak_queue_depth, queue.qsize())

            for _ in range(workers_n):
                await queue.put(None)

            await queue.join()
            await asyncio.gather(*worker_tasks)
            await flush_pending(force=True)
        finally:
            self._active_queue = None

        elapsed_s = max(1e-6, time.perf_counter() - t0)
        eps = len(events) / elapsed_s
        self.stats.last_throughput_eps = eps
        self.stats.burst_history.append({
            "events": len(events),
            "succeeded": burst_ok,
            "dlq": burst_dlq,
            "retries": burst_retries,
            "deduplicated": burst_dedup,
            "throughput_eps": round(eps, 1),
            "elapsed_ms": round(elapsed_s * 1000.0, 2),
        })

        return {
            "submitted": len(events),
            "succeeded": burst_ok,
            "dlq": burst_dlq,
            "retries": burst_retries,
            "deduplicated": burst_dedup,
            "elapsed_ms": round(elapsed_s * 1000.0, 2),
            "throughput_eps": round(eps, 1),
        }

    async def replay_dlq(self, fix_poison: bool = True) -> Dict:
        """Pop all DLQ events, optionally repair malformed payloads, and re-ingest."""
        raw_items = self.store.pop_all_dead_letters()
        if not raw_items:
            return {"replayed": 0, "succeeded": 0, "dlq": 0}

        repaired: List[IngestEvent] = []
        for item in raw_items:
            self._seen_ids.pop(item.get("event_id", ""), None)
            if fix_poison:
                if item.get("event_type") == "tick" and (item.get("price") is None or item.get("price", 0) <= 0):
                    item["price"] = 100.0
                if item.get("event_type") == "news" and not item.get("headline"):
                    item["headline"] = f"{item.get('symbol', 'NVDA')} maintains steady guidance"
                item["simulate_transient_failures"] = 0
            repaired.append(IngestEvent(**item))

        res = await self.process_events(repaired)
        return {"replayed": len(repaired), "succeeded": res["succeeded"], "dlq": res["dlq"]}


def build_synthetic_burst(n_events: int = 200, poison_rate: float = 0.05, seed: int = 42) -> List[IngestEvent]:
    """Generate a deterministic mixed burst of ticks, news, transient errors, and poison events."""
    rng = random.Random(seed)
    events: List[IngestEvent] = []
    ts_base = int(time.time() * 1000)

    for i in range(n_events):
        sym = SYMBOLS[i % len(SYMBOLS)]
        is_poison = rng.random() < poison_rate
        is_news = rng.random() < 0.35
        ev_id = f"ev-{ts_base}-{i}"

        if is_news:
            headline = (
                ""
                if is_poison
                else f"{sym} {'beats quarterly estimates' if rng.random() > 0.45 else 'warns of supply bottleneck'}"
            )
            events.append(
                IngestEvent(
                    event_id=ev_id,
                    event_type="news",
                    symbol=sym,
                    timestamp="2026-12-01T10:00:00Z",
                    headline=headline,
                    simulate_transient_failures=1 if (not is_poison and rng.random() < 0.05) else 0,
                )
            )
        else:
            price = -10.0 if is_poison else round(90.0 + rng.random() * 150.0, 2)
            events.append(
                IngestEvent(
                    event_id=ev_id,
                    event_type="tick",
                    symbol=sym,
                    timestamp="2026-12-01T10:00:00Z",
                    price=price,
                    volume=int(100 + rng.random() * 5000),
                )
            )
    return events


async def benchmark_workers(n_events: int = 300, worker_counts: tuple = (1, 4, 8)) -> List[Dict]:
    """Benchmark ingestion throughput across 1 vs 4 vs 8 asyncio workers in isolation."""
    results: List[Dict] = []
    base_events = build_synthetic_burst(n_events=n_events, poison_rate=0.0, seed=99)
    for w in worker_counts:
        tmp_store = PipelineStore(db_path=":memory:")
        tmp_pipe = AsyncIngestionPipeline(store=tmp_store, num_workers=w, batch_size=25, rate_limit_per_sec=50000.0)
        # Fresh event_ids per run
        evs = [ev.model_copy(update={"event_id": f"bench-{w}-{i}"}) for i, ev in enumerate(base_events)]
        res = await tmp_pipe.process_events(evs, num_workers=w, dedup=False)
        results.append({
            "workers": w,
            "events": n_events,
            "elapsed_ms": res["elapsed_ms"],
            "throughput_eps": res["throughput_eps"],
        })
        tmp_store.close()
    return results
