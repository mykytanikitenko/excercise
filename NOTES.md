# Notes

## Approach (how we tackled each issue)

- **Checked arithmetic.** Every arithmetic operation on the hot path uses
  `checked_*` (`checked_add` / `checked_sub`); overflow is an error, not a silent
  wrap. `available()` → `AvailableError::Underflow`, `try_increment` →
  `IncrementError::Overflow` (plus `AtCapacity`), `decrement` →
  `DecrementError::Underflow`, admissions `+= 1` → `AdmissionsError::Overflow`.

- **Error handling, public API unchanged.** Each fallible internal function has
  its own `thiserror` enum and returns `Result`. The public API keeps its exact
  signatures and handles errors at the boundary — `try_acquire` maps to
  `AcquireError`, `running` → `None` on a miss, `admissions` → `0`, and
  `set_max_running` / `reconcile` / `Permit::release` panic. Public API is stable
  (README "keep the public API" rule); only the implementation changed.

- **Bench-hypothesis tests written before optimization.** Criterion benches that
  isolate the Part 2 bottleneck hypotheses H1–H6, so every future fix can be
  measured before/after: `benches/bottlenecks.rs` (config-based, no feature) and
  `benches/internals.rs` (micro-benches gated by `--features bench`).

## Part 1: Incidents

| Incident | Root cause | Reproducing test | Fix |
|----------|------------|------------------|-----|
| INC-1 | `try_increment` check-then-act race over-admits; `running`/`available` unsigned underflow wedges the group | `a_single_slot_is_never_granted_twice_concurrently`, `running_count_recovers_after_concurrent_traffic` | CAS loop + `checked_*` arithmetic |
| INC-2 | `available()` = `max - running` underflows when `set_max_running` drops below `running` | `lowering_capacity_while_busy_must_not_panic_or_wedge_the_group` | `checked_sub` → error treated as 0 free slots |
| INC-3 | `try_acquire` picks one candidate and returns `Busy` instead of trying the next | `busy_is_not_returned_while_free_capacity_exists` | iterate candidates, fall through on `AtCapacity` |
| INC-4 | `Permit` has no `Drop`, so an abandoned permit leaks its slot | `dropping_a_permit_returns_its_slot` | `impl Drop for Permit` (idempotent) |

## Part 2: Performance

Machine (CPU and core count): 11th Gen Intel(R) Core(TM) i9-11950H @ 2.60GHz, 16 logical cores

| Bench | Before | After |
|-------|--------|-------|
| acquire_release/1  | 779 ns · 1.28 Melem/s | 694 ns · 1.44 Melem/s |
| acquire_release/4  | 1.44 µs · 2.77 Melem/s | 3.04 µs · 1.32 Melem/s |
| acquire_release/16 | 4.78 µs · 3.35 Melem/s | 10.79 µs · 1.48 Melem/s |

Changes, and why each one helps (or didn't):

-

Selection policy, and why:

## Part 3: Waiting for a slot

Implemented `acquire_timeout` and `queued` with a per-group `tokio::sync::Notify`.

- `try_acquire_now` is a shared helper: admit immediately or return `Ok(None)` when full. `try_acquire` maps `None` → `Busy`; `acquire_timeout` loops on it.
- Waiters register via a RAII `WaiterGuard` (`waiters: AtomicU64` per group) that deregisters on drop, so a cancelled future leaves the queue.
- Lost-wakeup safety: the waiter re-checks for a free slot after registering (double-check), and `Notify`'s self-arming permit covers the window before `.await`.
- `release` calls `notify_one()` after `decrement`, waking one waiter per freed slot — prompt, and no thundering herd.
- `queued(group)` reads the group's `waiters` counter; unknown group returns 0.

Result: `tests/waiting.rs` 6/6 green (immediate, unknown-group, release-wakeup, timeout, cancel-leaves-queue, no lost wakeups under 200 callers).

## Part 4: Global admission across 6 pods

## Bonus: INC-5 and INC-6

## Before shipping, I would still want

-
