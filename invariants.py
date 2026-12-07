"""Hard safety invariants. Every desired-state write passes through these."""
from __future__ import annotations

from models import PHASE_DIRECTIONS, Phase, Signal, Stage


class InvariantViolation(Exception):
    pass


def assert_safe_signals(signals: dict) -> None:
    """Invariant 1: NORTH+SOUTH and EAST+WEST must never both be live.
    Stricter than the spec: YELLOW on one axis with GREEN/YELLOW on the other is also illegal."""
    live = (Signal.GREEN, Signal.YELLOW)
    ns = any(signals[d] in live for d in PHASE_DIRECTIONS[Phase.NS])
    ew = any(signals[d] in live for d in PHASE_DIRECTIONS[Phase.EW])
    if ns and ew:
        raise InvariantViolation(f"conflicting signals: {signals}")


_ALLOWED = {
    (Stage.GREEN, Stage.YELLOW),
    (Stage.YELLOW, Stage.ALL_RED),
    (Stage.ALL_RED, Stage.GREEN),
    (Stage.ALL_RED, Stage.ALL_RED),  # recovery / re-assert
}


def check_transition(old_stage, old_phase, new_stage, new_phase, failsafe=False) -> None:
    """Invariant 2: GREEN -> YELLOW -> ALL_RED -> GREEN only. GREEN -> GREEN is forbidden.
    The only shortcut is a fail-safe drop to ALL_RED."""
    if failsafe and new_stage == Stage.ALL_RED:
        return
    if (old_stage, new_stage) not in _ALLOWED:
        raise InvariantViolation(f"illegal transition {old_stage} -> {new_stage}")
    if old_stage == Stage.GREEN and new_stage == Stage.YELLOW and new_phase != old_phase:
        raise InvariantViolation("yellow must be shown on the phase that was green")
