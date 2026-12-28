# SUPERVISION.md — the attos-services supervision contract

Crate: `attos-services` (zero external dependencies, std only, deterministic).

## Model

The `Supervisor` owns a flat list of children identified by `ChildId`. Each
child is described by a `ChildSpec`:

- `id` — unique within the supervisor (`StartError::DuplicateId` otherwise);
- `restart` — restart strategy; only `Restart::OneForOne` exists today. The
  enum is the extension point for `one_for_all` / `rest_for_one` later;
- `start` — a boxed function run at registration **and** on every restart. It
  is the child's whole lifecycle: the supervisor never inspects child state,
  it only observes `Ok(())` vs `Err`.

Time is **caller-supplied**: the supervisor starts at tick 0 and moves only via
`Supervisor::advance(ticks)`. There is no wall clock and no I/O, so every test
and every future conformance run is reproducible offline.

## Contract

1. **Start** — `start_child` runs the start function once. Failure means the
   child is never registered (`StartError::StartFailed`); a failed start does
   not consume an id and does not count toward restart intensity.
2. **one_for_one** — `on_crash(id)` kills exactly that child and restarts it by
   re-running its start function. Siblings are never stopped, restarted, or
   reordered. A failed restart leaves the child dead
   (`CrashOutcome::RestartFailed`) and does not increment its restart count.
3. **Intensity window** — `Intensity { max_restarts, period }` bounds restarts
   to `max_restarts` per `period` ticks. Each completed restart records the
   current tick. Before granting a restart the supervisor prunes records older
   than `period`; if `max_restarts` records remain, the supervisor enters
   `SupervisorState::Throttled` and the crashing child stays dead. `period`
   must be nonzero (`IntensityError::ZeroPeriod`); `max_restarts = 0` means any
   crash throttles immediately.
4. **Intensity reset** — `advance` prunes expired records and, when the window
   drops below `max_restarts`, returns the supervisor to `Running`. Children
   left dead by throttling are restarted explicitly via `revive(id)`, which
   counts toward the window like any other restart. Throttled supervisors
   reject `revive`.
5. **Observation** — `state`, `is_alive`, `restart_count` (total, monotonic per
   child), `child_ids`, `restarts_in_window` are read-only views.

## Determinism notes

- Restart records are pruned with `now - t >= period`, i.e. a restart at tick
  `t` is in-window while `now - t < period`. A record made at tick `t` expires
  exactly when the clock reaches `t + period`.
- `advance` saturates at `u64::MAX`; a saturated clock drains everything.
- Throttling is checked **before** restart accounting, so a throttled crash
  never records a tick and never restarts.

## What is tested

Unit tests (in `src/lib.rs`) and integration tests
(`tests/integration.rs`) cover:

- happy path: start, crash-restart with `one_for_one` isolation;
- duplicate id, failed start (not registered), unknown child on crash/revive;
- restart storm → throttle → siblings unaffected;
- intensity reset after the window drains, including revive and a second
  storm;
- restart count accumulation across multiple storms;
- failed restart keeps the child dead and uncounted;
- `max_restarts = 0` throttles on the first crash;
- zero-period intensity rejected.

## What is not yet proven

- **Conformance to OTP semantics is partial.** Real OTP supervisors terminate
  on intensity overflow (taking children down with them); this supervisor
  throttles and recovers instead. That is a deliberate, documented divergence,
  not a verified equivalence — an OTP-parity test suite would need to encode
  which behaviours must match.
- Only `one_for_one` is implemented; `one_for_all`, `rest_for_one`, and
  temporary/Transient restart types are unmodelled.
- Child *shutdown* (orderly stop, shutdown budget in ticks) is not modelled;
  kills are instantaneous.
- There is no proof, only tests: the window arithmetic is checked by concrete
  cases, not by a property suite (no arbitrary tick/restart interleavings yet).
- The Atto example under `atto/supervised-service.atto` is a syntax sketch for
  the future actor-native service definition; it is not executed by anything.