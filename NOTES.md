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
| INC-1 | | | |
| INC-2 | | | |
| INC-3 | | | |
| INC-4 | | | |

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

## Part 4: Global admission across 6 pods

## Bonus: INC-5 and INC-6

## Before shipping, I would still want

-
