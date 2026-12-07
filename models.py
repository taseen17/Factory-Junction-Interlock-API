"""Domain models. Framework-agnostic: no FastAPI, DB, or asyncio imports."""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional


class Direction(str, Enum):
    NORTH = "NORTH"
    SOUTH = "SOUTH"
    EAST = "EAST"
    WEST = "WEST"


class Phase(str, Enum):
    """A phase is a group of non-conflicting directions. Scheduling whole phases
    (not single directions) makes conflicting greens impossible by construction."""
    NS = "NS"
    EW = "EW"


PHASE_DIRECTIONS = {
    Phase.NS: (Direction.NORTH, Direction.SOUTH),
    Phase.EW: (Direction.EAST, Direction.WEST),
}


def phase_of(direction: Direction) -> Phase:
    return Phase.NS if direction in PHASE_DIRECTIONS[Phase.NS] else Phase.EW


class Signal(str, Enum):
    RED = "RED"
    YELLOW = "YELLOW"
    GREEN = "GREEN"
    UNKNOWN = "UNKNOWN"  # actual state not yet confirmed (e.g. after a restart)


class Stage(str, Enum):
    GREEN = "GREEN"
    YELLOW = "YELLOW"
    ALL_RED = "ALL_RED"


class Mode(str, Enum):
    AUTOMATIC = "AUTOMATIC"
    MANUAL = "MANUAL"
    EMERGENCY = "EMERGENCY"
    DEGRADED = "DEGRADED"  # fail-safe: all red until an operator recovers


class VehicleType(str, Enum):
    EMERGENCY = "EMERGENCY"
    TRUCK = "TRUCK"
    FORKLIFT = "FORKLIFT"
    EMPLOYEE_VEHICLE = "EMPLOYEE_VEHICLE"


class EventType(str, Enum):
    VEHICLE_ARRIVED = "VEHICLE_ARRIVED"
    VEHICLE_CLEARED = "VEHICLE_CLEARED"


class CommandType(str, Enum):
    MANUAL_GREEN_REQUEST = "MANUAL_GREEN_REQUEST"
    RETURN_TO_AUTOMATIC = "RETURN_TO_AUTOMATIC"


class AckStatus(str, Enum):
    ACK = "ACK"
    NACK = "NACK"
    OFFLINE = "OFFLINE"


class ControllerStatus(str, Enum):
    ONLINE = "ONLINE"
    OFFLINE = "OFFLINE"


class Outcome(str, Enum):
    APPLIED = "APPLIED"
    DUPLICATE = "DUPLICATE"  # same event_id seen before
    STALE = "STALE"          # sequence_no not newer than last seen for the vehicle
    IGNORED = "IGNORED"      # valid but a no-op (e.g. clearing a vehicle not queued)
    REJECTED = "REJECTED"    # command refused by policy


Signals = dict  # Direction -> Signal


def signals_for(phase: Optional[Phase], stage: Stage) -> Signals:
    sig = {d: Signal.RED for d in Direction}
    if phase is not None and stage in (Stage.GREEN, Stage.YELLOW):
        colour = Signal.GREEN if stage == Stage.GREEN else Signal.YELLOW
        for d in PHASE_DIRECTIONS[phase]:
            sig[d] = colour
    return sig


def all_red() -> Signals:
    return signals_for(None, Stage.ALL_RED)


def unknown_signals() -> Signals:
    return {d: Signal.UNKNOWN for d in Direction}


@dataclass
class EngineConfig:
    yellow_seconds: float = 5.0
    all_red_seconds: float = 2.0
    min_green_seconds: float = 10.0
    manual_ttl_seconds: float = 60.0
    ack_timeout_seconds: float = 3.0
    # Scoring (see scheduler.py)
    queue_weight: float = 1.0
    wait_weight: float = 0.5          # per second of the longest wait in the phase
    starvation_seconds: float = 60.0
    starvation_bonus: float = 500.0
    starvation_growth: float = 20.0   # extra points per second waited beyond the threshold
    type_weights: dict = field(default_factory=lambda: {
        VehicleType.EMERGENCY: 1000.0,
        VehicleType.TRUCK: 5.0,
        VehicleType.FORKLIFT: 3.0,
        VehicleType.EMPLOYEE_VEHICLE: 1.0,
    })


@dataclass
class QueuedVehicle:
    vehicle_id: str
    vehicle_type: VehicleType
    direction: Direction
    arrived_at: float


@dataclass
class PendingCommand:
    command_id: str
    signals: Signals
    sent_at: float


# ---- Effects / results returned by the engine (the engine never does I/O itself)

@dataclass(frozen=True)
class SendToController:
    junction_id: str
    command_id: str
    signals: dict


@dataclass(frozen=True)
class AuditEntry:
    ts: float
    junction_id: str
    event_type: str
    direction: Optional[Direction]
    mode: Mode
    details: dict[str, Any]


@dataclass
class Result:
    outcome: Outcome
    reason: str = ""
    effects: list = field(default_factory=list)
