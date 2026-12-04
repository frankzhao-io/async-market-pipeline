from fastapi.testclient import TestClient

from async_market_pipeline.api import create_app


def test_api_burst_dlq_replay_and_metrics():
    app = create_app(db_path=":memory:")
    client = TestClient(app)

    h = client.get("/health")
    assert h.status_code == 200
    assert h.json()["status"] == "ok"

    burst = client.post(
        "/api/simulate-burst",
        json={"n_events": 100, "num_workers": 4, "poison_rate": 0.1, "rate_limit_per_sec": 10000},
    )
    assert burst.status_code == 200
    bdata = burst.json()
    assert bdata["submitted"] == 100
    assert bdata["succeeded"] + bdata["dlq"] == 100
    assert bdata["dlq"] > 0

    dlq = client.get("/api/dlq")
    assert dlq.status_code == 200
    assert len(dlq.json()["dead_letters"]) == bdata["dlq"]

    rep = client.post("/api/dlq/replay", json={"fix_poison": True})
    assert rep.status_code == 200
    assert rep.json()["replayed"] == bdata["dlq"]
    assert rep.json()["dlq"] == 0

    m = client.get("/metrics")
    assert m.status_code == 200
    assert m.json()["persisted"]["signals"] == 100
    assert m.json()["persisted"]["dead_letters"] == 0

    rst = client.post("/api/reset")
    assert rst.status_code == 200
    assert client.get("/metrics").json()["persisted"]["signals"] == 0


def test_api_symbol_filter_empty_dlq_and_validation_errors():
    app = create_app(db_path=":memory:")
    client = TestClient(app)

    # Empty DLQ replay returns 0s
    empty_rep = client.post("/api/dlq/replay", json={"fix_poison": True})
    assert empty_rep.status_code == 200
    assert empty_rep.json() == {"replayed": 0, "succeeded": 0, "dlq": 0}

    # Direct /api/ingest batch with mixed symbols
    ingest = client.post(
        "/api/ingest",
        json={
            "events": [
                {
                    "event_id": "ev-1",
                    "event_type": "tick",
                    "symbol": "NVDA",
                    "timestamp": "2026-12-01T10:00:00Z",
                    "price": 135.5,
                },
                {
                    "event_id": "ev-2",
                    "event_type": "news",
                    "symbol": "AAPL",
                    "timestamp": "2026-12-01T10:00:01Z",
                    "headline": "AAPL posts record services growth",
                },
            ]
        },
    )
    assert ingest.status_code == 200
    assert ingest.json()["succeeded"] == 2

    # Symbol filter on GET /api/signals
    nvda_only = client.get("/api/signals?symbol=nvda&limit=20")
    assert nvda_only.status_code == 200
    sigs = nvda_only.json()["signals"]
    assert len(sigs) == 1
    assert sigs[0]["symbol"] == "NVDA"

    # 422 validation errors
    assert client.post("/api/ingest", json={"events": []}).status_code == 422
    assert (
        client.post(
            "/api/ingest",
            json={
                "events": [
                    {
                        "event_id": "bad-type",
                        "event_type": "invalid_type",
                        "symbol": "NVDA",
                        "timestamp": "2026-12-01T10:00:00Z",
                    }
                ]
            },
        ).status_code
        == 422
    )
    assert client.post("/api/simulate-burst", json={"n_events": 5, "poison_rate": 0.9}).status_code == 422

    bench = client.post("/api/benchmark-workers", json={"n_events": 120})
    assert bench.status_code == 200
    assert [r["workers"] for r in bench.json()["results"]] == [1, 4, 8]
