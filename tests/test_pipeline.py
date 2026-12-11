import asyncio
import time

from async_market_pipeline.models import IngestEvent
from async_market_pipeline.pipeline import AsyncIngestionPipeline, TokenBucketLimiter, build_synthetic_burst
from async_market_pipeline.storage import PipelineStore


def test_concurrent_burst_zero_data_loss(tmp_path):
    db_file = tmp_path / "wal_test.db"
    store = PipelineStore(db_path=db_file)
    pipeline = AsyncIngestionPipeline(store=store, num_workers=4, batch_size=20)

    events = build_synthetic_burst(n_events=120, poison_rate=0.0, seed=7)
    res = asyncio.run(pipeline.process_events(events))

    assert res["submitted"] == 120
    assert res["succeeded"] == 120
    assert res["dlq"] == 0
    assert store.counts() == {"signals": 120, "dead_letters": 0}
    assert pipeline.stats.batches_flushed >= 6
    store.close()


def test_transient_retry_and_dlq_replay():
    store = PipelineStore(db_path=":memory:")
    pipeline = AsyncIngestionPipeline(store=store, num_workers=2, batch_size=10, max_retries=2, retry_base_delay_s=0.001)

    events = [
        IngestEvent(
            event_id="transient-ok",
            event_type="news",
            symbol="NVDA",
            timestamp="2026-12-01T10:00:00Z",
            headline="NVDA beats estimates",
            simulate_transient_failures=2,
        ),
        IngestEvent(
            event_id="poison-bad-price",
            event_type="tick",
            symbol="AAPL",
            timestamp="2026-12-01T10:00:00Z",
            price=-5.0,
        ),
    ]

    res = asyncio.run(pipeline.process_events(events))
    assert res["succeeded"] == 1
    assert res["retries"] == 2
    assert res["dlq"] == 1
    assert store.counts() == {"signals": 1, "dead_letters": 1}

    replay_res = asyncio.run(pipeline.replay_dlq(fix_poison=True))
    assert replay_res == {"replayed": 1, "succeeded": 1, "dlq": 0}
    assert store.counts() == {"signals": 2, "dead_letters": 0}
    store.close()


def test_token_bucket_rate_limiter_enforces_pacing():
    async def run_limit():
        limiter = TokenBucketLimiter(rate_per_sec=100.0, capacity=2.0)
        t0 = time.perf_counter()
        for _ in range(5):
            await limiter.acquire()
        return time.perf_counter() - t0

    elapsed = asyncio.run(run_limit())
    assert elapsed >= 0.02


def test_idempotency_deduplication_skips_duplicates():
    store = PipelineStore(db_path=":memory:")
    pipeline = AsyncIngestionPipeline(store=store, num_workers=2, batch_size=10)

    ev = IngestEvent(
        event_id="dup-1",
        event_type="tick",
        symbol="NVDA",
        timestamp="2026-12-01T10:00:00Z",
        price=125.0,
    )
    res1 = asyncio.run(pipeline.process_events([ev, ev], dedup=True))
    assert res1["succeeded"] == 1
    assert res1["deduplicated"] == 1
    assert pipeline.stats.deduplicated_total == 1
    assert store.counts()["signals"] == 1
    store.close()


def test_transient_tracker_cleaned_up_and_empty_dlq_replay():
    store = PipelineStore(db_path=":memory:")
    pipeline = AsyncIngestionPipeline(store=store, num_workers=2, batch_size=5, max_retries=1, retry_base_delay_s=0.001)

    # Empty DLQ replay returns zeros
    assert asyncio.run(pipeline.replay_dlq()) == {"replayed": 0, "succeeded": 0, "dlq": 0}

    events = [
        IngestEvent(
            event_id="retry-succeed",
            event_type="tick",
            symbol="NVDA",
            timestamp="2026-12-01T10:00:00Z",
            price=125.0,
            simulate_transient_failures=1,
        ),
        IngestEvent(
            event_id="retry-exhaust",
            event_type="tick",
            symbol="AAPL",
            timestamp="2026-12-01T10:00:00Z",
            price=180.0,
            simulate_transient_failures=3,
        ),
    ]
    res = asyncio.run(pipeline.process_events(events))
    assert res["succeeded"] == 1
    assert res["dlq"] == 1
    assert len(pipeline._transient_tracker) == 0
    store.close()


def test_batch_boundary_remainder_flush_and_symbol_filter():
    store = PipelineStore(db_path=":memory:")
    pipeline = AsyncIngestionPipeline(store=store, num_workers=2, batch_size=10)

    # 11 events = 1 full batch of 10 + 1 remainder flushed at end
    events = build_synthetic_burst(n_events=11, poison_rate=0.0, seed=11)
    res = asyncio.run(pipeline.process_events(events))
    assert res["succeeded"] == 11
    assert store.counts()["signals"] == 11
    assert pipeline.stats.batches_flushed >= 2

    nvda_signals = store.list_signals(limit=50, symbol="nvda")
    assert len(nvda_signals) > 0
    assert all(s.symbol == "NVDA" for s in nvda_signals)
    store.close()


def test_p99_latency_spike_detector_and_peak_queue():
    store = PipelineStore(db_path=":memory:")
    pipeline = AsyncIngestionPipeline(
        store=store,
        num_workers=2,
        batch_size=10,
        rate_limit_per_sec=200.0,
        spike_threshold_ms=0.1,
    )
    events = build_synthetic_burst(n_events=30, poison_rate=0.0, seed=7)
    res = asyncio.run(pipeline.process_events(events))
    assert res["succeeded"] == 30
    snap = pipeline.stats.snapshot(store=store, queue_depth=pipeline.current_queue_depth, workers=pipeline.num_workers)
    assert snap["p99_latency_ms"] >= snap["p95_latency_ms"]
    assert snap["latency_spikes_total"] > 0
    assert snap["spike_rate_pct"] > 0.0
    assert snap["peak_queue_depth"] >= 1
    store.close()
