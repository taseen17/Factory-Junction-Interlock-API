"""Transport layer (REST). Thin: validates input, hands intents to the junction actor, returns views."""
from __future__ import annotations

import os
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, ConfigDict, Field

from fake_controller import ControllerBehavior, FakeController
from runtime import CONFIG_KEYS, JunctionRuntime, RuntimeManager
from models import AckStatus, CommandType, Direction, EventType, Mode, Outcome, VehicleType
from repository import DuplicateJunction, Repository


# ------------------------------------------------------------------ schemas
class TelemetryEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: str = Field(min_length=1, max_length=128)
    event_type: EventType
    vehicle_id: str = Field(min_length=1, max_length=128)
    vehicle_type: VehicleType
    direction: Direction            # assumption: not in the spec's field list, but required to queue
    sequence_no: int = Field(ge=0)
    timestamp: datetime
    junction_id: Optional[str] = None  # optional when exactly one junction exists


class CommandBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    command_type: CommandType
    direction: Optional[Direction] = None
    operator_id: Optional[str] = Field(default=None, max_length=64)
    ttl_seconds: Optional[float] = Field(default=None, gt=0, le=600)


class JunctionCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,32}$")
    name: str = Field(min_length=1, max_length=64)
    config: dict[str, float] = Field(default_factory=dict)


class AckBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    junction_id: str
    status: AckStatus
    command_id: Optional[str] = None       # default: the latest command sent to that junction
    delay_seconds: float = Field(default=0, ge=0, le=30)
    reported_signals: Optional[dict[Direction, str]] = None  # simulate a controller reporting a wrong state


class BehaviorBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: ControllerBehavior
    ack_delay_seconds: float = Field(default=0.05, ge=0, le=10)


# ------------------------------------------------------------------ app
def create_app(db_path: Optional[str] = None) -> FastAPI:
    db_path = db_path or os.environ.get("JUNCTION_DB", "junction.db")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        repo = Repository(db_path)
        controller = FakeController()
        mgr = RuntimeManager(repo, controller)
        await mgr.load_all()
        if not mgr.runtimes:  # first boot: seed one junction (it is data, not hardcoded in the engine)
            await mgr.create("J-A", "Junction A", {})
        app.state.mgr = mgr
        yield
        await mgr.shutdown()
        repo.close()

    app = FastAPI(title="Factory Junction Interlock API", lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

    def rt_of(junction_id: str) -> JunctionRuntime:
        rt = app.state.mgr.runtimes.get(junction_id)
        if not rt:
            raise HTTPException(404, f"junction '{junction_id}' not found")
        return rt

    @app.post("/api/telemetry/events")
    async def ingest(ev: TelemetryEvent):
        jid = ev.junction_id
        if jid is None:
            runtimes = app.state.mgr.runtimes
            if len(runtimes) != 1:
                raise HTTPException(422, "junction_id required when multiple junctions exist")
            jid = next(iter(runtimes))
        rt = rt_of(jid)
        result, view = await rt.submit(lambda e, now: e.handle_telemetry(
            now, ev.event_id, ev.event_type, ev.vehicle_id, ev.vehicle_type, ev.direction,
            ev.sequence_no, ev.timestamp.isoformat()))
        # Duplicates/stale events are valid & idempotent -> 200, with the outcome in the body.
        return {"outcome": result.outcome, "reason": result.reason, "state": view}

    @app.get("/api/junctions")
    async def list_junctions():
        return [{"id": jid, "name": rt.name, "mode": rt.engine.mode, "stage": rt.engine.stage}
                for jid, rt in app.state.mgr.runtimes.items()]

    @app.post("/api/junctions", status_code=201)
    async def create_junction(body: JunctionCreate):
        bad = set(body.config) - CONFIG_KEYS
        if bad or any(v <= 0 for v in body.config.values()):
            raise HTTPException(422, f"invalid config keys/values: {sorted(bad) or 'must be > 0'}")
        try:
            rt = await app.state.mgr.create(body.id, body.name, body.config)
        except DuplicateJunction:
            raise HTTPException(409, f"junction '{body.id}' already exists")
        return rt.peek()

    @app.get("/api/junctions/{junction_id}")
    async def get_junction(junction_id: str):
        return rt_of(junction_id).peek()

    @app.post("/api/junctions/{junction_id}/commands")
    async def command(junction_id: str, body: CommandBody):
        rt = rt_of(junction_id)
        result, view = await rt.submit(lambda e, now: e.command(
            now, body.command_type, body.direction, body.operator_id, body.ttl_seconds))
        if result.outcome == Outcome.REJECTED:
            raise HTTPException(409, {"outcome": result.outcome, "reason": result.reason, "state": view})
        return {"outcome": result.outcome, "reason": result.reason, "state": view}

    @app.get("/api/junctions/{junction_id}/history")
    async def history(junction_id: str, event_type: Optional[str] = None, direction: Optional[Direction] = None,
                      mode: Optional[Mode] = None, since: Optional[float] = None,
                      before_id: Optional[int] = None, limit: int = Query(100, ge=1, le=500)):
        rt_of(junction_id)
        return app.state.mgr.repo.history(junction_id, event_type, direction.value if direction else None,
                                          mode.value if mode else None, since, before_id, limit)

    @app.post("/api/controller/ack")
    async def controller_ack(body: AckBody):
        mgr = app.state.mgr
        rt_of(body.junction_id)
        ctrl = mgr.controller
        cid = body.command_id
        if cid is None:
            latest = ctrl.latest.get(body.junction_id)
            if latest is None and body.status != AckStatus.OFFLINE:
                raise HTTPException(409, "no command has been sent to this controller yet")
            cid = latest.command_id if latest else "n/a"
        reported = {d.value: s for d, s in body.reported_signals.items()} if body.reported_signals else None
        if body.delay_seconds > 0:  # delayed ACK: scheduled in the background, request returns at once
            ctrl.schedule(body.junction_id, cid, body.status, reported, body.delay_seconds)
            return {"scheduled": True, "command_id": cid, "delay_seconds": body.delay_seconds}
        await mgr.deliver_ack(body.junction_id, cid, body.status, reported)
        return {"scheduled": False, "command_id": cid, "state": rt_of(body.junction_id).peek()}

    @app.post("/api/junctions/{junction_id}/controller/behavior")
    async def set_behavior(junction_id: str, body: BehaviorBody):
        rt_of(junction_id)
        app.state.mgr.controller.set_behavior(junction_id, body.mode, body.ack_delay_seconds)
        return {"junction_id": junction_id, "mode": body.mode, "ack_delay_seconds": body.ack_delay_seconds}

    @app.get("/api/health")
    async def health():
        return {"ok": True, "time": time.time()}

    return app


app = create_app()
