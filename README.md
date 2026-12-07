# Factory Junction Traffic & Bay Interlock System

Backend for the CSI Smart Tech assessment (V3). Event-driven junction controller with a framework-agnostic
domain engine, SQLite persistence, a simulated PLC, and a REST API.

## Run

```bash
pip install -r requirements.txt
uvicorn api.main:app --port 8000        # use ONE worker (see Concurrency)
pytest -q                               # 25 tests (16 domain, 9 API)
```

- Interactive API docs / collection: `http://localhost:8000/docs` (OpenAPI at `/openapi.json`).
- DB file: `junction.db` (override with `JUNCTION_DB=/path/file.db`). On first boot one junction, `J-A`, is
  seeded as *data*; nothing in the domain engine references it.

### API summary

| Method | Path | Purpose |
|---|---|---|
| POST | `/api/telemetry/events` | Idempotent `VEHICLE_ARRIVED` / `VEHICLE_CLEARED` ingestion |
| GET / POST | `/api/junctions` | List / create a junction dynamically (optional timing/scoring overrides) |
| GET | `/api/junctions/{id}` | Live view: desired vs actual signals, queues, mode, controller status |
| POST | `/api/junctions/{id}/commands` | `MANUAL_GREEN_REQUEST`, `RETURN_TO_AUTOMATIC` |
| GET | `/api/junctions/{id}/history` | Append-only audit log; filter by `event_type`, `direction`, `mode`, `since`, `before_id`, `limit` |
| POST | `/api/controller/ack` | Simulate ACK / NACK / OFFLINE, optional `delay_seconds`, optional wrong `reported_signals` |
| POST | `/api/junctions/{id}/controller/behavior` | Fake PLC: `AUTO_ACK` (default) or `HOLD` (stays silent, forcing an ack timeout) |

Status codes: malformed payload -> 422; unknown junction -> 404; duplicate/stale/no-op events -> 200 with
`outcome` in the body (they are valid and idempotent); command refused by policy -> 409.

---

## 1. Architecture & Concurrency Strategy

```
 REST (FastAPI)  ->  JunctionRuntime (asyncio queue + 1 worker per junction)  ->  JunctionEngine (pure domain)
                                   |                                                   |
                          SQLite repository  <--  effects (AuditEntry, SendToController)
                                   |
                          FakeController (simulated PLC) --acks--> back into the same queue
```

| Layer | Folder | Rule |
|---|---|---|
| Transport | `api/main.py` | Validates input, submits an *intent* to the junction actor, returns a view. Never writes signal state. |
| Actor / runtime | `api/runtime.py` | One queue + one worker per junction; owns persistence and controller dispatch. |
| Domain engine | `domain/` | No FastAPI/DB/asyncio imports. Time is injected (`now`), so it is tested without HTTP or sleeping. |
| Persistence | `storage/repository.py` | SQLite: junction snapshot + audit log. |
| Controller adapter | `adapters/fake_controller.py` | Simulated PLC; answers asynchronously in background tasks. |

The engine never performs I/O. Each call returns a `Result` whose *effects* (`AuditEntry`,
`SendToController`) the runtime persists and executes.

**Concurrency strategy: per-junction actor.** Every event, command, controller ack and timer tick for a
junction is placed on that junction's `asyncio.Queue` and applied one at a time by a single worker task. Events
arriving milliseconds apart are therefore serialised and cannot interleave inside the state machine, so no locks
are needed. Engine methods are synchronous (no `await` inside), so read endpoints that peek at the engine can
never observe a half-applied step. Timers are not `sleep()` calls: a 100 ms ticker task enqueues `tick(now)`, and
stage deadlines (5 s yellow, 2 s all-red) are plain timestamps in the state. No HTTP handler ever sleeps.

Caveat: the actor lives in process memory, so the service must run as **one process** (one uvicorn worker). Scaling
out would need DB row locking or a per-junction owner/lease (see Next Steps).

## 2. Scheduling & State Machine

### State machine

```
GREEN(A) --5s--> YELLOW(A) --2s--> ALL_RED --(ACK confirmed)--> GREEN(B)
```

- Scheduling is by **phase**: `NS` (NORTH+SOUTH) and `EW` (EAST+WEST). Because only one phase can ever be
  non-red, conflicting greens are impossible by construction.
- Invariants are also enforced in code on every desired-state write (`domain/invariants.py`):
  1. `assert_safe_signals`: NS and EW may never both be GREEN/YELLOW (stricter than the spec).
  2. `check_transition`: only GREEN->YELLOW->ALL_RED->GREEN is legal; GREEN->GREEN raises. The only shortcut is
     a fail-safe drop to ALL_RED.
  3. Clients only send intents (events/commands); signal states are never writable through the API.
  4. `desired` and `actual` are tracked separately. GREEN is **never** granted until the controller has ACKed
     ALL_RED. If `actual != desired` for more than 3 s, or on a NACK / OFFLINE / wrong reported state, the junction
     enters `DEGRADED` and drops to ALL_RED.
- If the scheduler picks the phase that is already green, nothing happens (no GREEN->GREEN).
- A minimum green of 10 s prevents flip-flopping in AUTOMATIC mode (not applied to emergency/manual).

### Scoring formula (deterministic)

```
score(phase) = queue_weight x vehicles_waiting_in_phase                    (queue size, weight 1)
             + sum(type_weight of each waiting vehicle)                    (priority)
             + wait_weight x longest_wait_seconds                          (wait time, 0.5/s)
             + [ if longest_wait >= 60 s:  500 + 20 x (longest_wait - 60) ]   (starvation protection)
```

Type weights: EMERGENCY 1000, TRUCK 5, FORKLIFT 3, EMPLOYEE_VEHICLE 1. An empty phase scores 0.
**Tie-break:** keep the current phase; with no current phase, NS before EW. The starvation term grows without
bound, so a starved phase eventually beats any finite queue (a test with a permanently busy NS phase proves the
lone EW vehicle is served before 90 s; without the term it would take about 120 s). All constants live in
`EngineConfig` and can be overridden per junction at creation.

### Modes and arbitration policy

| Mode | Meaning |
|---|---|
| AUTOMATIC | Scheduler picks phases by score. |
| MANUAL | Operator holds a phase via `MANUAL_GREEN_REQUEST` (still goes through YELLOW -> ALL_RED). |
| EMERGENCY | An emergency vehicle is queued; its phase is served. |
| DEGRADED | Fail-safe, all red, until an operator recovers. |

- **Conflicting operator commands:** last valid command wins; the superseded operator is recorded in the audit log
  (`MANUAL_SUPERSEDED`). Re-requesting the same phase extends the expiry.
- **Emergency during MANUAL:** emergency wins. The manual override is cancelled (not resumed), the junction runs
  YELLOW -> ALL_RED -> GREEN for the emergency direction (it never skips yellow), and returns to AUTOMATIC once
  all emergency vehicles are cleared. Manual requests and `RETURN_TO_AUTOMATIC` are rejected (409) while an
  emergency is active. With several emergencies, the oldest is served first.
- **Manual expiry:** a manual override auto-expires after 60 s (configurable per request via `ttl_seconds`) and
  reverts to AUTOMATIC (`MANUAL_EXPIRED`).
- **Emergency while DEGRADED:** the vehicle is queued and audited but no preemption happens, because the
  controller cannot be trusted. An operator must recover first.
- **Recovering from DEGRADED:** `RETURN_TO_AUTOMATIC` is accepted only if the controller is ONLINE; it re-asserts
  ALL_RED and waits for a confirming ACK before any GREEN.

### Telemetry rules

- **Idempotency:** a repeated `event_id` returns `DUPLICATE` and changes nothing (dedup window: last 2,000 ids
  per junction, persisted).
- **Out-of-order:** `sequence_no` is treated as per-`vehicle_id`. A number not greater than the last seen is
  `STALE` and ignored (but audited). A `VEHICLE_CLEARED` arriving before its `VEHICLE_ARRIVED` records a tombstone,
  so the late arrival is stale and no ghost vehicle appears.
- **Queues never go below 0:** queues are *derived* from the set of waiting vehicles, so clearing an unknown
  vehicle is a no-op (`IGNORED`).
- Wait times use the server clock at ingestion; the event's own `timestamp` is stored in the audit log only.

## 3. Crash Recovery Protocol

**What is persisted** (one SQLite transaction per engine step): mode, queued vehicles (with arrival times),
per-vehicle last sequence number, the dedup window, manual override info, controller status, command counter,
plus every audit entry. The audit log has triggers that abort `UPDATE`/`DELETE`, so it is append-only.

**Write-ahead rule:** desired state and audit rows are committed *before* a command is sent to the controller.

**On restart** (`RuntimeManager.load_all`): each junction is rebuilt with `JunctionEngine.from_dict(...)`, then
`start(now)` runs:
1. The physical state is treated as **unknown** (`actual = UNKNOWN`).
2. The engine forces **ALL_RED** (a deliberate fail-safe shortcut that skips yellow) and sends it to the controller.
3. GREEN is not granted until the controller ACKs all-red and the 2 s all-red interval has passed. If no ACK
   arrives within 3 s, the junction goes DEGRADED.
4. Queues, dedup memory, and manual/emergency intent are preserved, so the scheduler then resumes normally.
   Replaying an old event after restart returns `DUPLICATE`.

**Killed mid-transition:** the stage itself is not restored, which is intentional. Whether the crash happened in
GREEN, YELLOW or ALL_RED, recovery always lands in ALL_RED, which is the safe state for every case. The audit log
shows an `ENGINE_STARTED` entry marking each recovery. Not simulated: a real PLC should keep its own hardware
conflict monitor, because software can't help while the process is down.

## 4. Assumptions / Questions / Requirement Issues

1. **Events have no direction in the spec's field list**, but a vehicle cannot be queued without one. I added a
   required `direction` field. I'd normally ask the reviewers.
2. **`junction_id` is not in the event spec** either. It is optional in the payload and resolved automatically when
   exactly one junction exists; otherwise the request is rejected (422).
3. **`sequence_no` scope is ambiguous** (global, per sender, or per vehicle?). I assumed per `vehicle_id`.
4. **"Immediately" safe transition for emergencies:** I interpreted this as "start YELLOW immediately, ignoring
   minimum green", so the emergency direction gets green after about 7 s (5 s yellow + 2 s all-red). It can't be
   faster without violating invariant 2.
5. **Stricter safety than specified:** YELLOW on one axis together with GREEN/YELLOW on the other is also
   rejected. GREEN is gated on a *confirmed* all-red.
6. **Mode semantics were left open** (what DEGRADED vs FAIL_SAFE mean, who may recover). I used a single DEGRADED
   mode that is also the fail-safe state, recovered by an operator.
7. **Context lists AGVs**, but the vehicle types do not. AGVs would have to be reported as one of the four listed
   types.
8. **Junction topology:** every junction is a 4-way NS/EW intersection. Different topologies (T-junctions, more
   phases) would need a configurable phase model.
9. **Wait time uses the server clock**, to avoid trusting device clocks.
10. **Trade-offs:** SQLite for simplicity; the whole snapshot is rewritten on each change (fine at this scale);
    CORS is wide open for local development; there is no authentication or operator identity beyond a free-text
    `operator_id`.

## 5. Implementation Status & Next Steps

**Completed**
- Domain engine: state machine, invariants, deterministic scoring, emergency preemption, manual override with
  expiry, desired vs actual tracking, ack-timeout/NACK/OFFLINE/divergence handling, late-ack protection.
- REST API: telemetry ingestion (validation, dedup, out-of-order, non-negative queues), commands, history with
  filters, controller ack simulation (including delayed ACK), dynamic junction creation.
- Persistence and crash recovery (snapshot + immutable audit log), documented above.
- Tests: 16 domain tests (including a randomised fuzz run of the safety invariants) and 9 API tests (validation,
  idempotency, a 40-request concurrent burst, commands, restart recovery, audit immutability).

**Partially implemented**
- Crash recovery covers state restore and forced ALL_RED, but there is no automated kill-9-mid-transition test.
- If an invariant ever raises mid-step, the error is logged but the engine does not yet force itself to DEGRADED.

**Not implemented (yet)**
- Operator Console frontend (live view, control/simulation panel, "Concurrent Stress Test" button, filterable audit
  view, junction switcher/creation form, error banners).
- MQTT transport (optional/bonus).

**What I would build next**
1. The Operator Console (React + polling the `GET /api/junctions/{id}` and `/history` endpoints).
2. A dedicated `processed_events` table instead of persisting the dedup window inside the snapshot.
3. Async DB access, and a lease/row-locking scheme so the service can run on multiple instances.
4. Authentication and operator identity; per-junction topology configuration.
5. A kill-and-restart test that crashes the process during each stage.

## 6. AI / Tool Usage

- I used Claude to design and generate most of the backend. I am still learning the code and have documented what I understand.
- Python, FastAPI, SQLite, and pytest were used locally to run and verify everything.

