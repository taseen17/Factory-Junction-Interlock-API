"""Per-junction actor: ONE asyncio queue + ONE worker task is the only thing that touches an engine.
Race conditions are impossible by construction: every event, command, ack and timer tick is
serialised through the queue. Engine calls are synchronous (no await inside), so even read
endpoints that peek at the engine from the event loop can never see a half-applied step."""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Callable, Optional

from fake_controller import FakeController
from engine import JunctionEngine
from models import AckStatus, AuditEntry, Direction, EngineConfig, SendToController, Signal
from repository import Repository

log = logging.getLogger("junction")
TICK_SECONDS = 0.1
CONFIG_KEYS = {"yellow_seconds", "all_red_seconds", "min_green_seconds", "manual_ttl_seconds",
               "ack_timeout_seconds", "queue_weight", "wait_weight", "starvation_seconds",
               "starvation_bonus", "starvation_growth"}


def build_config(overrides: dict) -> EngineConfig:
    cfg = EngineConfig()
    for k, v in overrides.items():
        if k in CONFIG_KEYS:
            setattr(cfg, k, float(v))
    return cfg


class JunctionRuntime:
    def __init__(self, name: str, config: dict, engine: JunctionEngine, repo: Repository,
                 controller: FakeController):
        self.name, self.config_overrides = name, config
        self.engine, self.repo, self.controller = engine, repo, controller
        self.queue: asyncio.Queue = asyncio.Queue()
        self._tasks: list[asyncio.Task] = []

    def start_tasks(self):
        self._tasks = [asyncio.create_task(self._worker()), asyncio.create_task(self._ticker())]

    async def stop(self):
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def submit(self, fn: Callable):
        """fn(engine, now) -> Result. Returns (Result, view) once the worker has applied + persisted it."""
        fut = asyncio.get_running_loop().create_future()
        self.queue.put_nowait((fn, fut))
        return await fut

    async def _worker(self):
        while True:
            fn, fut = await self.queue.get()
            try:
                now = time.time()
                result = fn(self.engine, now)
                self._commit(result, now)
                if fut and not fut.done():
                    fut.set_result((result, self.engine.view(now)))
            except Exception as exc:  # noqa: BLE001
                log.exception("engine step failed on %s", self.engine.junction_id)
                if fut and not fut.done():
                    fut.set_exception(exc)

    async def _ticker(self):
        while True:
            await asyncio.sleep(TICK_SECONDS)
            if self.queue.qsize() < 20:  # don't pile up ticks if the worker is behind
                self.queue.put_nowait((lambda e, now: e.tick(now), None))

    def _commit(self, result, now):
        if not result.effects:
            return
        audits = [f for f in result.effects if isinstance(f, AuditEntry)]
        # Write-ahead: persist desired state + audit BEFORE actuating the controller.
        self.repo.save(self.engine.junction_id, self.engine.to_dict(), audits, now)
        for fx in result.effects:
            if isinstance(fx, SendToController):
                self.controller.send(fx)

    def peek(self) -> dict:
        v = self.engine.view(time.time())
        v.update(name=self.name,
                 controller_behavior=self.controller.behavior.get(self.engine.junction_id, "AUTO_ACK"),
                 latest_command_id=(self.controller.latest[self.engine.junction_id].command_id
                                    if self.engine.junction_id in self.controller.latest else None))
        return v


class RuntimeManager:
    def __init__(self, repo: Repository, controller: FakeController):
        self.repo, self.controller = repo, controller
        self.runtimes: dict[str, JunctionRuntime] = {}
        controller.on_ack = self.deliver_ack

    async def load_all(self):
        """Crash recovery: rebuild every engine from its snapshot, then start() -> forced ALL_RED."""
        for row in self.repo.list_junctions():
            cfg = build_config(row["config"])
            engine = JunctionEngine.from_dict(row["state"], cfg)
            await self._launch(row["id"], row["name"], row["config"], engine)

    async def create(self, jid: str, name: str, config: dict) -> JunctionRuntime:
        engine = JunctionEngine(jid, build_config(config))
        self.repo.create_junction(jid, name, config, engine.to_dict(), time.time())  # raises if duplicate
        return await self._launch(jid, name, config, engine)

    async def _launch(self, jid, name, config, engine):
        rt = JunctionRuntime(name, config, engine, self.repo, self.controller)
        self.runtimes[jid] = rt
        rt.start_tasks()
        await rt.submit(lambda e, now: e.start(now))
        return rt

    async def deliver_ack(self, junction_id, command_id, status: AckStatus, reported: Optional[dict]):
        rt = self.runtimes.get(junction_id)
        if rt:
            rep = {Direction(k): Signal(v) for k, v in reported.items()} if reported else None
            await rt.submit(lambda e, now: e.controller_ack(now, command_id, status, rep))

    async def shutdown(self):
        await self.controller.shutdown()
        for rt in self.runtimes.values():
            await rt.stop()
