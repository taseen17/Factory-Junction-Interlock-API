from concurrent.futures import ThreadPoolExecutor
import time

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from storage.repository import Repository


def ev(i, **kw):
    base = dict(event_id=f"e{i}", event_type="VEHICLE_ARRIVED", vehicle_id=f"v{i}", vehicle_type="TRUCK",
                direction="NORTH", sequence_no=1, timestamp="2026-12-06T10:00:00Z")
    base.update(kw)
    return base


def total(state):
    return sum(sum(d.values()) for d in state["queues"].values())


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / "t.db")


def test_validation_rejects_malformed(db):
    with TestClient(create_app(db)) as c:
        assert c.post("/api/telemetry/events", json={"event_id": "x"}).status_code == 422
        assert c.post("/api/telemetry/events", json=ev(1, sequence_no=-1)).status_code == 422
        assert c.post("/api/telemetry/events", json=ev(1, vehicle_type="TANK")).status_code == 422
        assert c.post("/api/telemetry/events", json=ev(1, extra="no")).status_code == 422
        assert c.post("/api/telemetry/events", json=ev(1, junction_id="nope")).status_code == 404


def test_idempotent_ingestion_and_non_negative_queue(db):
    with TestClient(create_app(db)) as c:
        assert c.post("/api/telemetry/events", json=ev(1)).json()["outcome"] == "APPLIED"
        r = c.post("/api/telemetry/events", json=ev(1)).json()
        assert r["outcome"] == "DUPLICATE" and total(r["state"]) == 1
        r = c.post("/api/telemetry/events", json=ev(2, event_type="VEHICLE_CLEARED", sequence_no=5)).json()
        assert r["outcome"] == "IGNORED" and total(r["state"]) == 1


def test_concurrent_burst_is_serialised(db):
    with TestClient(create_app(db)) as c:
        with ThreadPoolExecutor(16) as ex:
            res = list(ex.map(lambda i: c.post("/api/telemetry/events", json=ev(i)).json()["outcome"], range(40)))
        assert res.count("APPLIED") == 40
        assert total(c.get("/api/junctions/J-A").json()) == 40


def test_commands_and_history_filters(db):
    with TestClient(create_app(db)) as c:
        assert c.post("/api/junctions/J-A/commands", json={"command_type": "MANUAL_GREEN_REQUEST"}).status_code == 409
        r = c.post("/api/junctions/J-A/commands",
                   json={"command_type": "MANUAL_GREEN_REQUEST", "direction": "EAST", "operator_id": "op1"})
        assert r.status_code == 200 and r.json()["state"]["mode"] == "MANUAL"
        h = c.get("/api/junctions/J-A/history", params={"event_type": "MANUAL_GREEN_REQUEST"}).json()
        assert len(h) == 1 and h[0]["direction"] == "EAST"
        assert all(x["mode"] == "MANUAL" for x in c.get("/api/junctions/J-A/history", params={"mode": "MANUAL"}).json())


def test_create_junction_dynamic_and_duplicate(db):
    with TestClient(create_app(db)) as c:
        r = c.post("/api/junctions", json={"id": "J-B", "name": "Junction B", "config": {"yellow_seconds": 3}})
        assert r.status_code == 201
        assert c.post("/api/junctions", json={"id": "J-B", "name": "x"}).status_code == 409
        assert c.post("/api/junctions", json={"id": "J-C", "name": "x", "config": {"bogus": 1}}).status_code == 422
        assert {j["id"] for j in c.get("/api/junctions").json()} == {"J-A", "J-B"}
        assert c.post("/api/telemetry/events", json=ev(1)).status_code == 422  # ambiguous junction


def test_offline_ack_enters_degraded_then_needs_recovery(db):
    with TestClient(create_app(db)) as c:
        r = c.post("/api/controller/ack", json={"junction_id": "J-A", "status": "OFFLINE"})
        assert r.json()["state"]["mode"] == "DEGRADED"
        assert c.post("/api/junctions/J-A/commands", json={"command_type": "RETURN_TO_AUTOMATIC"}).status_code == 409
        assert c.post("/api/controller/ack", json={"junction_id": "J-A", "status": "ACK"}).status_code == 200
        r = c.post("/api/junctions/J-A/commands", json={"command_type": "RETURN_TO_AUTOMATIC"})
        assert r.status_code == 200 and r.json()["state"]["mode"] == "AUTOMATIC"


def test_hold_behavior_times_out_into_degraded(db):
    with TestClient(create_app(db)) as c:
        c.post("/api/junctions/J-A/controller/behavior", json={"mode": "HOLD"})
        c.post("/api/junctions/J-A/commands", json={"command_type": "MANUAL_GREEN_REQUEST", "direction": "NORTH"})
        time.sleep(0.2)
        c.post("/api/junctions/J-A/commands", json={"command_type": "RETURN_TO_AUTOMATIC"})
        deadline = time.time() + 6
        while time.time() < deadline and c.get("/api/junctions/J-A").json()["mode"] != "DEGRADED":
            time.sleep(0.2)
        s = c.get("/api/junctions/J-A").json()
        assert s["mode"] == "DEGRADED" and set(s["desired_signals"].values()) == {"RED"}


def test_restart_recovers_state_and_forces_all_red(db):
    with TestClient(create_app(db)) as c:
        c.post("/api/telemetry/events", json=ev(1))
        c.post("/api/telemetry/events", json=ev(2, direction="WEST"))
        time.sleep(2.5)  # let it reach GREEN
    with TestClient(create_app(db)) as c:   # "crash" + restart
        s = c.get("/api/junctions/J-A").json()
        assert total(s) == 2 and s["stage"] == "ALL_RED"
        assert c.post("/api/telemetry/events", json=ev(1)).json()["outcome"] == "DUPLICATE"  # dedup survives
        types = [h["event_type"] for h in c.get("/api/junctions/J-A/history", params={"limit": 500}).json()]
        assert types.count("ENGINE_STARTED") == 2


def test_audit_log_is_immutable(db):
    with TestClient(create_app(db)) as c:
        c.post("/api/telemetry/events", json=ev(1))
    repo = Repository(db)
    with pytest.raises(Exception, match="append-only"):
        repo.conn.execute("DELETE FROM audit_log")
    with pytest.raises(Exception, match="append-only"):
        repo.conn.execute("UPDATE audit_log SET event_type='x'")
