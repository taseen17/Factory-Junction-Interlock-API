"""Deterministic phase scoring. Pure functions, no clock access (caller passes `now`).

score(phase) = queue_weight * (#vehicles waiting in the phase)
             + sum(type_weight of each waiting vehicle)          # priority
             + wait_weight * (seconds the longest-waiting vehicle has waited)
             + starvation_bonus + starvation_growth * (max_wait - starvation_seconds)
               once that longest wait >= starvation_seconds (grows without bound, so a
               starved phase eventually beats any finite queue)
An empty phase scores 0. Ties: keep the current phase, else NS before EW.
"""
from __future__ import annotations

from typing import Iterable, Optional

from models import PHASE_DIRECTIONS, EngineConfig, Phase, QueuedVehicle


def score_phase(phase: Phase, vehicles: Iterable[QueuedVehicle], now: float, cfg: EngineConfig) -> float:
    dirs = PHASE_DIRECTIONS[phase]
    mine = [v for v in vehicles if v.direction in dirs]
    if not mine:
        return 0.0
    score = cfg.queue_weight * len(mine)
    score += sum(cfg.type_weights[v.vehicle_type] for v in mine)
    max_wait = max(0.0, max(now - v.arrived_at for v in mine))
    score += cfg.wait_weight * max_wait
    if max_wait >= cfg.starvation_seconds:
        score += cfg.starvation_bonus + cfg.starvation_growth * (max_wait - cfg.starvation_seconds)
    return score


def choose_phase(current: Optional[Phase], vehicles: Iterable[QueuedVehicle], now: float,
                 cfg: EngineConfig) -> Phase:
    vehicles = list(vehicles)
    order = [Phase.NS, Phase.EW]
    if current in order:
        order.remove(current)
        order.insert(0, current)  # current phase wins ties
    scores = {p: score_phase(p, vehicles, now, cfg) for p in order}
    best = order[0]
    for p in order[1:]:
        if scores[p] > scores[best]:  # strictly greater to displace
            best = p
    return best
