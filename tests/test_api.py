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
