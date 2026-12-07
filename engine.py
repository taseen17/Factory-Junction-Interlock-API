"""Junction state machine. Framework-agnostic and I/O-free.

The engine is NOT thread-safe on purpose: the transport layer guarantees a single writer
per junction (one asyncio queue/worker per junction), so no locks are needed here.
Time is injected (`now`, epoch seconds), so tests are deterministic and never sleep.
Every public method returns a Result whose `effects` (SendToController, AuditEntry)
the caller must execute/persist.
"""
from __future__ import annotations

from collections import OrderedDict
from typing import Optional

from invariants import assert_safe_signals, check_transition
from models import (
    AckStatus, AuditEntry, CommandType, ControllerStatus, Direction, EngineConfig, EventType,
    Mode, Outcome, PendingCommand, Phase, QueuedVehicle, Result, SendToController, Signal,
    Stage, VehicleType, all_red, phase_of, signals_for, unknown_signals,
)
from scheduler import choose_phase

MAX_SEEN_EVENTS = 2_000  # bounded dedup window (persisted with the snapshot)


class JunctionEngine:
    def __init__(self, junction_id: str, config: Optional[EngineConfig] = None):
        self.junction_id = junction_id
        self.cfg = config or EngineConfig()
        self.mode = Mode.AUTOMATIC
        self.stage = Stage.ALL_RED
        self.active_phase: Optional[Phase] = None
        self.next_phase: Optional[Phase] = None
        self.stage_deadline: Optional[float] = None
        self.green_started_at: Optional[float] = None
        self.desired = all_red()
        self.actual = unknown_signals()          # Invariant 4: tracked separately
        self.desired_since = 0.0
        self.pending: Optional[PendingCommand] = None
        self.controller_status = ControllerStatus.ONLINE
        self.vehicles: dict[str, QueuedVehicle] = {}   # queues are DERIVED from this -> never < 0
        self.last_seq: dict[str, int] = {}
        self.seen_events: OrderedDict[str, None] = OrderedDict()
        self.manual_phase: Optional[Phase] = None
        self.manual_expires_at: Optional[float] = None
        self.manual_operator: Optional[str] = None
        self._cmd_counter = 0
        self._fx: list = []

    # ------------------------------------------------------------------ helpers
    def _audit(self, now, event_type, direction=None, **details):
        self._fx.append(AuditEntry(now, self.junction_id, event_type, direction, self.mode, details))

    def _result(self, outcome, reason=""):
        fx, self._fx = self._fx, []
        return Result(outcome, reason, fx)

    def _send(self, now, signals):
        assert_safe_signals(signals)
        self._cmd_counter += 1
        cid = f"{self.junction_id}-{self._cmd_counter}"
        self.desired = dict(signals)
        self.desired_since = now
        self.pending = PendingCommand(cid, dict(signals), now)
        self._fx.append(SendToController(self.junction_id, cid, dict(signals)))

    def _set_stage(self, now, stage, phase, failsafe=False):
        check_transition(self.stage, self.active_phase, stage, phase, failsafe)
        self.stage = stage
        if stage == Stage.GREEN:
            self.active_phase = phase
            self.green_started_at = now
            self.stage_deadline = None
            self.next_phase = None
        elif stage == Stage.YELLOW:
            self.stage_deadline = now + self.cfg.yellow_seconds
        else:
            self.stage_deadline = now + self.cfg.all_red_seconds
        self._send(now, signals_for(self.active_phase, stage))

    def _confirmed_all_red(self):
        return all(self.actual[d] == Signal.RED for d in Direction)

    def _enter_degraded(self, now, reason):
        if self.mode == Mode.DEGRADED:
            return
        self.mode = Mode.DEGRADED
        self.manual_phase = self.manual_expires_at = self.manual_operator = None
        self._audit(now, "MODE_DEGRADED", reason=reason)
        self._set_stage(now, Stage.ALL_RED, self.active_phase, failsafe=True)

    def _mode_target(self) -> Optional[Phase]:
        if self.mode == Mode.EMERGENCY:
            em = [v for v in self.vehicles.values() if v.vehicle_type == VehicleType.EMERGENCY]
            if em:  # oldest emergency first (deterministic)
                return phase_of(min(em, key=lambda v: (v.arrived_at, v.vehicle_id)).direction)
        elif self.mode == Mode.MANUAL:
            return self.manual_phase
        return None

    # ------------------------------------------------------------------ lifecycle
    def start(self, now: float) -> Result:
        """Call on boot and after crash recovery. Physical state is unknown, so force ALL_RED and
        require a confirmed ACK before any GREEN is granted."""
        self._fx = []
        self.actual = unknown_signals()
        self._audit(now, "ENGINE_STARTED", restored_mode=self.mode.value)
        self._set_stage(now, Stage.ALL_RED, self.active_phase, failsafe=True)
        return self._result(Outcome.APPLIED)

    # ------------------------------------------------------------------ telemetry
    def handle_telemetry(self, now: float, event_id: str, event_type: EventType, vehicle_id: str,
                         vehicle_type: VehicleType, direction: Direction, sequence_no: int,
                         event_timestamp: Optional[str] = None) -> Result:
        self._fx = []
        info = dict(event_id=event_id, vehicle_id=vehicle_id, vehicle_type=vehicle_type.value,
                    sequence_no=sequence_no, event_timestamp=event_timestamp)
        if event_id in self.seen_events:                      # idempotency
            self._audit(now, "DUPLICATE_EVENT", direction, **info)
            return self._result(Outcome.DUPLICATE, "event_id already processed")
        self.seen_events[event_id] = None
        if len(self.seen_events) > MAX_SEEN_EVENTS:
            self.seen_events.popitem(last=False)

        last = self.last_seq.get(vehicle_id)
        if last is not None and sequence_no <= last:          # out-of-order / replay
            self._audit(now, "STALE_EVENT", direction, last_seq=last, **info)
            return self._result(Outcome.STALE, f"sequence_no {sequence_no} <= last {last}")
        self.last_seq[vehicle_id] = sequence_no  # also set for CLEARED-before-ARRIVED (tombstone)

        if event_type == EventType.VEHICLE_ARRIVED:
            if vehicle_id in self.vehicles:
                self._audit(now, "ARRIVAL_IGNORED", direction, reason="already queued", **info)
                return self._result(Outcome.IGNORED, "vehicle already queued")
            self.vehicles[vehicle_id] = QueuedVehicle(vehicle_id, vehicle_type, direction, now)
            self._audit(now, "VEHICLE_ARRIVED", direction, **info)
            if vehicle_type == VehicleType.EMERGENCY and self.mode in (Mode.AUTOMATIC, Mode.MANUAL, Mode.EMERGENCY):
                if self.mode != Mode.EMERGENCY:
                    previous = self.mode
                    self.mode = Mode.EMERGENCY
                    self.manual_phase = self.manual_expires_at = self.manual_operator = None
                    self._audit(now, "EMERGENCY_PREEMPT", direction, previous_mode=previous.value)
                self._advance(now)  # start the safe transition immediately
            return self._result(Outcome.APPLIED)

        # VEHICLE_CLEARED
        if vehicle_id not in self.vehicles:
            self._audit(now, "CLEAR_IGNORED", direction, reason="vehicle not queued", **info)
            return self._result(Outcome.IGNORED, "vehicle not queued")
        del self.vehicles[vehicle_id]
        self._audit(now, "VEHICLE_CLEARED", direction, **info)
        return self._result(Outcome.APPLIED)

    # ------------------------------------------------------------------ commands
    def command(self, now: float, command_type: CommandType, direction: Optional[Direction] = None,
                operator_id: Optional[str] = None, ttl: Optional[float] = None) -> Result:
        self._fx = []
        if command_type == CommandType.MANUAL_GREEN_REQUEST:
            if direction is None:
                return self._reject(now, command_type, "direction required")
            if self.mode == Mode.EMERGENCY:
                return self._reject(now, command_type, "emergency in progress", direction, operator_id)
            if self.mode == Mode.DEGRADED:
                return self._reject(now, command_type, "junction degraded", direction, operator_id)
            phase = phase_of(direction)
            if self.mode == Mode.MANUAL and self.manual_phase != phase:   # conflicting operators
                self._audit(now, "MANUAL_SUPERSEDED", direction, previous_operator=self.manual_operator,
                            new_operator=operator_id)
            self.mode = Mode.MANUAL
            self.manual_phase = phase
            self.manual_operator = operator_id
            self.manual_expires_at = now + (ttl or self.cfg.manual_ttl_seconds)  # re-request extends
            self._audit(now, "MANUAL_GREEN_REQUEST", direction, operator_id=operator_id,
                        expires_at=self.manual_expires_at)
            self._advance(now)
            return self._result(Outcome.APPLIED)

        if command_type == CommandType.RETURN_TO_AUTOMATIC:
            if self.mode == Mode.EMERGENCY:
                return self._reject(now, command_type, "emergency in progress", operator_id=operator_id)
            if self.mode == Mode.AUTOMATIC:
                return self._result(Outcome.IGNORED, "already automatic")
            if self.mode == Mode.DEGRADED:
                if self.controller_status != ControllerStatus.ONLINE:
                    return self._reject(now, command_type, "controller offline", operator_id=operator_id)
                self.mode = Mode.AUTOMATIC
                self.next_phase = None
                self._audit(now, "RECOVERED_FROM_DEGRADED", operator_id=operator_id)
                self._set_stage(now, Stage.ALL_RED, self.active_phase, failsafe=True)
                return self._result(Outcome.APPLIED)
            self.mode = Mode.AUTOMATIC
            self.manual_phase = self.manual_expires_at = self.manual_operator = None
            self._audit(now, "RETURN_TO_AUTOMATIC", operator_id=operator_id)
            return self._result(Outcome.APPLIED)
        return self._reject(now, command_type, "unknown command")

    def _reject(self, now, command_type, reason, direction=None, operator_id=None):
        self._audit(now, "COMMAND_REJECTED", direction, command=str(command_type), reason=reason,
                    operator_id=operator_id)
        return self._result(Outcome.REJECTED, reason)

    # ------------------------------------------------------------------ controller feedback
    def controller_ack(self, now: float, command_id: str, status: AckStatus,
                       reported_signals: Optional[dict] = None) -> Result:
        self._fx = []
        if status == AckStatus.OFFLINE:
            self.controller_status = ControllerStatus.OFFLINE
            self._audit(now, "CONTROLLER_OFFLINE", command_id=command_id)
            self._enter_degraded(now, "controller offline")
            return self._result(Outcome.APPLIED)
        if self.pending is None or self.pending.command_id != command_id:
            # Late/duplicate/superseded ack: must NOT be treated as confirming the current desired state.
            self._audit(now, "ACK_IGNORED", command_id=command_id, status=status.value,
                        current=self.pending.command_id if self.pending else None)
            return self._result(Outcome.IGNORED, "ack for superseded or unknown command")
        if status == AckStatus.NACK:
            self.pending = None
            self._audit(now, "CONTROLLER_NACK", command_id=command_id)
            self._enter_degraded(now, "command NACKed")
            return self._result(Outcome.APPLIED)
        self.controller_status = ControllerStatus.ONLINE
        self.actual = dict(reported_signals) if reported_signals else dict(self.pending.signals)
        self.pending = None
        self._audit(now, "CONTROLLER_ACK", command_id=command_id)
        if self.mode != Mode.DEGRADED and self.actual != self.desired:
            self._audit(now, "STATE_DIVERGENCE", desired={d.value: s.value for d, s in self.desired.items()},
                        actual={d.value: s.value for d, s in self.actual.items()})
            self._enter_degraded(now, "actual != desired")
        return self._result(Outcome.APPLIED)

    # ------------------------------------------------------------------ time
    def tick(self, now: float) -> Result:
        """Called by the transport layer's async timer loop (e.g. every 100ms)."""
        self._fx = []
        if self.mode == Mode.MANUAL and self.manual_expires_at is not None and now >= self.manual_expires_at:
            self.mode = Mode.AUTOMATIC
            self.manual_phase = self.manual_expires_at = self.manual_operator = None
            self._audit(now, "MANUAL_EXPIRED")
        if self.mode != Mode.DEGRADED and self.actual != self.desired \
                and now - self.desired_since > self.cfg.ack_timeout_seconds:
            self._audit(now, "ACK_TIMEOUT", command_id=self.pending.command_id if self.pending else None)
            self._enter_degraded(now, "ack timeout / divergence")
        if self.mode == Mode.EMERGENCY and not any(
                v.vehicle_type == VehicleType.EMERGENCY for v in self.vehicles.values()):
            self.mode = Mode.AUTOMATIC
            self._audit(now, "EMERGENCY_CLEARED")
        self._advance(now)
        return self._result(Outcome.APPLIED)

    def _advance(self, now):
        if self.mode == Mode.DEGRADED:
            return
        if self.stage == Stage.YELLOW:
            if now >= self.stage_deadline:
                self._set_stage(now, Stage.ALL_RED, self.active_phase)
        elif self.stage == Stage.ALL_RED:
            # Never grant GREEN unless the controller CONFIRMED all-red (desired != actual).
            if now >= self.stage_deadline and self._confirmed_all_red():
                target = (self._mode_target() or self.next_phase
                          or choose_phase(self.active_phase, self.vehicles.values(), now, self.cfg))
                self._set_stage(now, Stage.GREEN, target)
                self._audit(now, "PHASE_GREEN", phase=target.value)
        else:  # GREEN
            target = self._mode_target()
            if target is None and self.mode == Mode.AUTOMATIC \
                    and now - self.green_started_at >= self.cfg.min_green_seconds:
                best = choose_phase(self.active_phase, self.vehicles.values(), now, self.cfg)
                if best != self.active_phase:
                    target = best
            if target is not None and target != self.active_phase:
                self._audit(now, "PHASE_CHANGE_STARTED", from_phase=self.active_phase.value,
                            to_phase=target.value)
                self.next_phase = target
                self._set_stage(now, Stage.YELLOW, self.active_phase)

    # ------------------------------------------------------------------ read models / persistence
    def queue_counts(self) -> dict:
        q = {d.value: {t.value: 0 for t in VehicleType} for d in Direction}
        for v in self.vehicles.values():
            q[v.direction.value][v.vehicle_type.value] += 1
        return q

    def view(self, now: float) -> dict:
        ser = lambda s: {d.value: v.value for d, v in s.items()}
        return {
            "junction_id": self.junction_id, "mode": self.mode.value, "stage": self.stage.value,
            "active_phase": self.active_phase.value if self.active_phase else None,
            "next_phase": self.next_phase.value if self.next_phase else None,
            "desired_signals": ser(self.desired), "actual_signals": ser(self.actual),
            "queues": self.queue_counts(), "controller_status": self.controller_status.value,
            "stage_deadline": self.stage_deadline, "manual_expires_at": self.manual_expires_at,
            "server_time": now,
        }

    def to_dict(self) -> dict:
        return {
            "junction_id": self.junction_id, "mode": self.mode.value,
            "active_phase": self.active_phase.value if self.active_phase else None,
            "next_phase": self.next_phase.value if self.next_phase else None,
            "controller_status": self.controller_status.value,
            "manual_phase": self.manual_phase.value if self.manual_phase else None,
            "manual_expires_at": self.manual_expires_at, "manual_operator": self.manual_operator,
            "vehicles": [{"vehicle_id": v.vehicle_id, "vehicle_type": v.vehicle_type.value,
                          "direction": v.direction.value, "arrived_at": v.arrived_at}
                         for v in self.vehicles.values()],
            "last_seq": dict(self.last_seq), "seen_events": list(self.seen_events),
            "cmd_counter": self._cmd_counter,
        }

    @classmethod
    def from_dict(cls, data: dict, config: Optional[EngineConfig] = None) -> "JunctionEngine":
        e = cls(data["junction_id"], config)
        e.mode = Mode(data["mode"])
        e.active_phase = Phase(data["active_phase"]) if data["active_phase"] else None
        e.next_phase = Phase(data["next_phase"]) if data["next_phase"] else None
        e.controller_status = ControllerStatus(data["controller_status"])
        e.manual_phase = Phase(data["manual_phase"]) if data["manual_phase"] else None
        e.manual_expires_at = data["manual_expires_at"]
        e.manual_operator = data["manual_operator"]
        e.vehicles = {v["vehicle_id"]: QueuedVehicle(v["vehicle_id"], VehicleType(v["vehicle_type"]),
                                                     Direction(v["direction"]), v["arrived_at"])
                      for v in data["vehicles"]}
        e.last_seq = dict(data["last_seq"])
        e.seen_events = OrderedDict((k, None) for k in data["seen_events"])
        e._cmd_counter = data["cmd_counter"]
        return e  # stage is NOT restored: call start() -> forced ALL_RED until controller confirms
