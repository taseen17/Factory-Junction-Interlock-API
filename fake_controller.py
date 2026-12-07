"""Simulated PLC / signal controller. Receives desired-state commands and answers asynchronously.
AUTO_ACK : acks every command after `ack_delay` seconds (default).
HOLD     : never answers by itself -> engine times out into DEGRADED unless an operator injects an ack."""
from __future__ import annotations

import asyncio
from enum import Enum

from models import AckStatus, SendToController


class ControllerBehavior(str, Enum):
    AUTO_ACK = "AUTO_ACK"
    HOLD = "HOLD"


class FakeController:
    def __init__(self):
        self.on_ack = None  # async (junction_id, command_id, AckStatus, reported|None) -> None
        self.behavior: dict[str, ControllerBehavior] = {}
        self.ack_delay: dict[str, float] = {}
        self.latest: dict[str, SendToController] = {}
        self._tasks: set[asyncio.Task] = set()

    def set_behavior(self, junction_id, behavior: ControllerBehavior, ack_delay: float = 0.05):
        self.behavior[junction_id] = behavior
        self.ack_delay[junction_id] = ack_delay

    def send(self, fx: SendToController) -> None:
        """Called by the runtime AFTER the desired state was persisted. Never blocks."""
        self.latest[fx.junction_id] = fx
        if self.behavior.get(fx.junction_id, ControllerBehavior.AUTO_ACK) == ControllerBehavior.AUTO_ACK:
            self.schedule(fx.junction_id, fx.command_id, AckStatus.ACK, fx.signals,
                          self.ack_delay.get(fx.junction_id, 0.05))

    def schedule(self, junction_id, command_id, status: AckStatus, reported, delay: float) -> None:
        task = asyncio.create_task(self._respond(junction_id, command_id, status, reported, delay))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _respond(self, junction_id, command_id, status, reported, delay):
        await asyncio.sleep(delay)  # background task, never inside an HTTP handler
        if self.on_ack:
            await self.on_ack(junction_id, command_id, status, reported)

    async def shutdown(self):
        for t in list(self._tasks):
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
