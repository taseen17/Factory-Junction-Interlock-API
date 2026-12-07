import random

import pytest

from domain.engine import JunctionEngine
from domain.invariants import InvariantViolation, assert_safe_signals, check_transition
from domain.models import (AckStatus, CommandType, Direction as D, EngineConfig, EventType as E, Mode,
                           Outcome, SendToController, Signal, Stage, VehicleType as V, all_red)


class Sim:
    """Drives the engine with simulated time and a fake controller. Never sleeps."""

    def __init__(self, auto_ack=True):
        self.t = 1000.0
        self.e = JunctionEngine("J-A")
        self.auto_ack = auto_ack
        self.sent = []
        self.trace = []  # (t, stage, active_phase) on every change
        self._n = 0
        self.apply(self.e.start(self.t))

    def apply(self, result):
        for fx in result.effects:
            if isinstance(fx, SendToController):
                self.sent.append(fx)
                if self.auto_ack:
                    self.apply(self.e.controller_ack(self.t, fx.command_id, AckStatus.ACK))
        key = (self.e.stage, self.e.active_phase)
        if not self.trace or self.trace[-1][1:] != key:
            self.trace.append((self.t, *key))
        return result

    def run(self, seconds, step=0.1):
        end = self.t + seconds
        while self.t < end - 1e-9:
            self.t += step
            self.apply(self.e.tick(self.t))
            assert_safe_signals(self.e.desired)

    def tel(self, kind, vid, vtype, direction, seq, eid=None):
        self._n += 1
        r = self.e.handle_telemetry(self.t, eid or f"ev{self._n}", kind, vid, vtype, direction, seq)
        return self.apply(r)

    def arrive(self, vid, vtype, direction, seq=1):
        return self.tel(E.VEHICLE_ARRIVED, vid, vtype, direction, seq)

    def clear(self, vid, vtype, direction, seq=2):
        return self.tel(E.VEHICLE_CLEARED, vid, vtype, direction, seq)

    def cmd(self, *a, **k):
        return self.apply(self.e.command(self.t, *a, **k))

    def total_queue(self):
        return sum(sum(t.values()) for t in self.e.queue_counts().values())


def test_startup_requires_confirmed_all_red_then_green():
    s = Sim()
    s.run(3)
    assert s.e.stage == Stage.GREEN


def test_clearance_sequence_and_timings():
    s = Sim()
    s.run(3)
    s.arrive("f1", V.FORKLIFT, D.EAST)
    s.run(30)
    stages = [x[1] for x in s.trace]
    assert stages[-4:] == [Stage.GREEN, Stage.YELLOW, Stage.ALL_RED, Stage.GREEN]
    t = [x[0] for x in s.trace[-4:]]
    assert 5.0 <= t[2] - t[1] <= 5.3      # yellow ~5s
    assert 2.0 <= t[3] - t[2] <= 2.3      # all-red ~2s
    assert s.trace[-1][2].value == "EW"


def test_green_to_green_forbidden():
    with pytest.raises(InvariantViolation):
        check_transition(Stage.GREEN, None, Stage.GREEN, None)


def test_conflicting_signals_rejected():
    sig = all_red()
    sig[D.NORTH] = Signal.GREEN
    sig[D.EAST] = Signal.GREEN
    with pytest.raises(InvariantViolation):
        assert_safe_signals(sig)


def test_duplicate_event_counted_once():
    s = Sim()
    assert s.tel(E.VEHICLE_ARRIVED, "v1", V.TRUCK, D.NORTH, 1, eid="dup").outcome == Outcome.APPLIED
    assert s.tel(E.VEHICLE_ARRIVED, "v1", V.TRUCK, D.NORTH, 1, eid="dup").outcome == Outcome.DUPLICATE
    assert s.total_queue() == 1


def test_clear_unknown_vehicle_never_negative():
    s = Sim()
    assert s.clear("ghost", V.TRUCK, D.NORTH).outcome == Outcome.IGNORED
    assert s.total_queue() == 0


def test_out_of_order_cleared_before_arrived_does_not_create_ghost():
    s = Sim()
    s.clear("v1", V.TRUCK, D.NORTH, seq=2)
    assert s.arrive("v1", V.TRUCK, D.NORTH, seq=1).outcome == Outcome.STALE
    assert s.total_queue() == 0


def test_emergency_preempts_manual_via_safe_sequence():
    s = Sim()
    s.run(3)
    s.cmd(CommandType.MANUAL_GREEN_REQUEST, direction=D.NORTH, operator_id="op1")
    s.run(1)
    s.arrive("amb", V.EMERGENCY, D.EAST)
    assert s.e.mode == Mode.EMERGENCY
    assert s.e.stage == Stage.YELLOW           # immediate, but never skipping yellow
    s.run(10)
    assert s.e.stage == Stage.GREEN and s.e.active_phase.value == "EW"
    # operators are locked out during an emergency
    assert s.cmd(CommandType.MANUAL_GREEN_REQUEST, direction=D.NORTH).outcome == Outcome.REJECTED
    s.clear("amb", V.EMERGENCY, D.EAST, seq=2)
    s.run(0.5)
    assert s.e.mode == Mode.AUTOMATIC


def test_manual_expires_and_last_command_wins():
    s = Sim()
    s.run(3)
    s.cmd(CommandType.MANUAL_GREEN_REQUEST, direction=D.NORTH, operator_id="a", ttl=5)
    s.cmd(CommandType.MANUAL_GREEN_REQUEST, direction=D.EAST, operator_id="b", ttl=5)
    assert s.e.manual_phase.value == "EW" and s.e.manual_operator == "b"
    s.run(6)
    assert s.e.mode == Mode.AUTOMATIC


def test_ack_timeout_enters_degraded_failsafe():
    s = Sim(auto_ack=False)
    s.run(5)
    assert s.e.mode == Mode.DEGRADED
    assert s.e.desired == all_red()


def test_late_ack_cannot_confirm_current_state():
    s = Sim(auto_ack=False)
    old = s.sent[0]
    s.run(5)
    assert s.e.mode == Mode.DEGRADED
    r = s.e.controller_ack(s.t, old.command_id, AckStatus.ACK)
    assert r.outcome == Outcome.IGNORED


def test_nack_and_offline_degrade_and_recovery_needs_online_controller():
    s = Sim(auto_ack=False)
    s.e.controller_ack(s.t, s.sent[0].command_id, AckStatus.ACK)
    s.run(0.1)
    s.e.controller_ack(s.t, "x", AckStatus.OFFLINE)
    assert s.e.mode == Mode.DEGRADED
    assert s.cmd(CommandType.RETURN_TO_AUTOMATIC).outcome == Outcome.REJECTED  # still offline


def test_reported_state_divergence_degrades():
    s = Sim(auto_ack=False)
    bad = all_red()
    bad[D.NORTH] = Signal.GREEN
    s.apply(s.e.controller_ack(s.t, s.sent[-1].command_id, AckStatus.ACK, reported_signals=bad))
    assert s.e.mode == Mode.DEGRADED


def test_starvation_protection_eventually_serves_minor_phase():
    """NS always has ~15 fresh vehicles (score ~60). Without the starvation bonus the lone EW
    vehicle (2 + 0.5*wait) would need ~120s; with it, it must be served by ~90s."""
    s = Sim()
    s.run(3)
    t0 = s.t
    s.arrive("lone", V.EMPLOYEE_VEHICLE, D.WEST)
    waited = None
    for i in range(200):
        for k in range(3):
            s.arrive(f"n{i}_{k}", V.FORKLIFT, D.NORTH)
        for v in [v for v in s.e.vehicles.values() if v.direction == D.NORTH and s.t - v.arrived_at > 5]:
            s.clear(v.vehicle_id, v.vehicle_type, D.NORTH)
        s.run(1)
        if s.e.stage == Stage.GREEN and s.e.active_phase.value == "EW":
            waited = s.t - t0
            break
    assert waited is not None and waited < 90


def test_snapshot_roundtrip_and_crash_recovery_forces_all_red():
    s = Sim()
    s.run(3)
    s.arrive("t1", V.TRUCK, D.SOUTH)
    data = s.e.to_dict()
    e2 = JunctionEngine.from_dict(data)
    res = e2.start(5000.0)
    assert e2.queue_counts()["SOUTH"]["TRUCK"] == 1
    assert e2.stage == Stage.ALL_RED and e2.desired == all_red()
    assert e2.actual != all_red()                        # unconfirmed until ACK
    e2.tick(5002.5)
    assert e2.stage == Stage.ALL_RED                     # no GREEN without confirmation
    assert any(isinstance(f, SendToController) for f in res.effects)


def test_fuzz_never_conflicts_and_queues_never_negative():
    rng = random.Random(7)
    s = Sim()
    dirs, types = list(D), list(V)
    seq = {}
    for step in range(1500):
        r = rng.random()
        vid = f"v{rng.randint(0, 25)}"
        seq[vid] = seq.get(vid, 0) + 1
        if r < 0.35:
            s.arrive(vid, rng.choice(types), rng.choice(dirs), seq[vid])
        elif r < 0.6:
            s.clear(vid, rng.choice(types), rng.choice(dirs), seq[vid])
        elif r < 0.7:
            s.cmd(CommandType.MANUAL_GREEN_REQUEST, direction=rng.choice(dirs), operator_id="op", ttl=rng.choice([3, 20]))
        elif r < 0.75:
            s.cmd(CommandType.RETURN_TO_AUTOMATIC)
        s.run(rng.choice([0.1, 0.5, 2.0]))
        assert all(c >= 0 for q in s.e.queue_counts().values() for c in q.values())
        assert_safe_signals(s.e.desired)
