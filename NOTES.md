# Notes

## The exercise: problem, API, and constraints

A Rust admission controller for a backend query service. Queries are admitted into one of several *clusters* inside a *group*; each cluster may run at most `max_running` queries concurrently, and the controller must never admit past that cap ("at most"). The caller supplies only a group name — the controller chooses the cluster, by the "roughly least-loaded" rule (admit to the cluster with the most free capacity; ties are unspecified).

The public API is the `AdmissionControl` trait, fixed by the assignment and kept unchanged throughout ("keep the public API" rule — only the implementation changed):

- `new(config: PoolConfig) -> Arc<Self>`
- `try_acquire(&self, group) -> Result<Permit, AcquireError>` — admit now, or `Busy`
- `acquire_timeout(&self, group, wait) -> Result<Permit, AcquireError>` — wait up to `wait` for a free slot (async)
- `running(&self, group, cluster) -> Option<u64>` — in-flight count (`None` for an unknown group/cluster)
- `queued(&self, group) -> u64` — waiters queued
- `admissions(&self, group, cluster) -> u64` — cumulative admissions
- `set_max_running(&self, group, cluster, max)` — resize a cluster's cap
- `reload(&self, config)` — swap the pool configuration (bonus)
- `reconcile(&self, group, cluster, fetch)` — reconcile a cluster's count against an external engine (bonus)

`AcquireError` is `UnknownGroup | Busy | Timeout`. Dependency budget: the only non-std crates allowed are `thiserror` (typed error enums) and `arc-swap` (lock-free copy-on-write map reads).

## Final design at a glance

The controller is one top-level type plus two private containers and a permit handle, all lock-free on the hot path:

- `ClusterPool { groups: ArcSwap<HashMap<String, Arc<Group>>> }` — the top-level map; reads go through `arc-swap` so a group lookup is a single lock-free pointer load (H7), and `reload` swaps it copy-on-write.
- `Group { clusters: Vec<Arc<ClusterState>>, waiters: AtomicU64, notify: Notify }` — one group's clusters plus its waiter queue.
- `ClusterState { name, max_running: AtomicU64, running: AtomicU64, admissions: AtomicU64 }` — one cluster's live state; every counter is an atomic so acquire/release are lock-free.
- `Permit { group: Arc<Group>, index: usize, released: bool }` — a handle to an admitted slot; holds the group (so it survives `reload`) and the cluster *index* (so release is O(1), no name scan).

**Acquire** (`try_acquire` → `try_acquire_now`): look up the group, then one in-place scan of `clusters` for the cluster with the greatest `available() = max_running − running`; reserve the slot with a CAS loop on `running` (the INC-1 atomic check-then-act), then bump `admissions` with one `fetch_add`. No free cluster → `Busy` (or `Ok(None)` internally for `acquire_timeout`); if the chosen cluster loses the CAS race it rescans instead of returning `Busy` (INC-3).

**Release** (`Permit::drop`): `running` decrement (checked, so a double release can't underflow — INC-4's idempotent `Drop`), then `notify_one()`, skipped when `waiters == 0` (H9).

**Wait** (`acquire_timeout`): loops `try_acquire_now` under a timeout; a RAII `WaiterGuard` bumps `waiters` on register and deregisters on drop so a cancelled future leaves the queue; the double-check plus `Notify`'s permit close the lost-wakeup window (Part 3).

**Control-plane**: `reload` reuses the existing `Arc<ClusterState>` for clusters present in both configs (only `max_running` updates) so in-flight permits still decrement the live counter (INC-6); `reconcile` applies the fetched engine count as an atomic *delta* on `running` rather than a blind overwrite (INC-5).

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
| acquire_release/1  | 779 ns · 1.28 Melem/s | 81 ns · 12.3 Melem/s |
| acquire_release/4  | 1.44 µs · 2.77 Melem/s | 0.68 µs · 5.9 Melem/s |
| acquire_release/16 | 4.78 µs · 3.35 Melem/s | 2.11 µs · 7.6 Melem/s |

> Note: the pre-optimization numbers (measured right after the incident fixes) regressed because the correctness fixes (CAS loop, checked arithmetic, `Drop`) cost throughput; the "After" column above is the final optimized result, which beats the starter across the board. The "After" figures are re-measured on the final post-bonus code: INC-6's reload fix restored `Vec<Arc<ClusterState>>` (undoing H14's contiguous `Vec<ClusterState>`), costing ~9% on `/1` and ~7% on `/16` versus the H14-only number recorded in Step 8 below.

**Final speedup vs starter:** `/1` 9.6×, `/4` 2.1×, `/16` 2.3×. The uncontended single acquire is ~10× faster (779 → 81 ns); the contended 16-thread path is 2.3× (4.78 → 2.11 µs) — the shared `running` CAS (H11) is the floor.

Changes, and why each one helps (or didn't):

- **Inline single-pass least-loaded selection (H3/H4).** Replaced
  `build_candidates` + `sort_by_key` + per-candidate `name` clones + a redundant
  `find` re-lookup with one in-place scan for the max-`available` cluster,
  falling through on `AtCapacity`. `acquire_release/1` 694 → 414 ns (−40%).
  `build_candidates`/`Candidate` are now `#[cfg(feature = "bench")]` (dead in
  production, kept only for the micro-bench).

- **UNSUCCESSFUL — per-cluster atomic `admissions` before removing the
  `clusters()` clone (regressed; do not repeat in isolation).** Hypothesis: the
  global `admissions` mutex was the high-thread bottleneck. Dropped the mutex +
  `format!` and moved the counter to a per-cluster `AtomicU64`. Result was a
  REGRESSION: `/1` 414 → 474 ns (+14%), `/4` +14%, `/16` +16%. Why: the new
  `record_admission` re-resolved the cluster through `find()` → `clusters()` (a
  `RwLock` read + full `Vec<Arc<ClusterState>>` clone + linear scan), so every
  acquire did that work twice. The mutex was never the contention — it was
  uncontended in this bench; the real cost is the per-iteration `clusters()`
  clone. Lesson: single-thread micro-bench cost (85 ns mutex) does not predict
  16-thread behavior — measure at the real thread count before assuming a lock is
  the bottleneck. (The atomic admissions itself is kept; it only needs the next
  fix to be a win.)

- **Borrow the group in place (H2/H5).** `try_acquire_now` and `release` use
  `group_arc()` and borrow `&group.clusters` instead of cloning the
  `Vec<Arc<ClusterState>>`; `record_admission` takes the already-resolved
  `&ClusterState`. This removes the per-iteration clone + linear scan that the
  previous attempt exposed.

Selection policy, and why: exact least-loaded. Each acquire scans the group's clusters once, in definition order, and admits to the cluster with the greatest `available() = max_running - running`; a cluster whose `running` exceeds a just-lowered `max_running` reads as 0 free and is skipped (the INC-2 behavior). Ties keep the first such cluster, so routing is deterministic and reproducible. Why this policy: (1) it is the README's "roughly least-loaded" made exact — load spreads toward the emptiest cluster, keeping every cluster in its efficient regime; (2) selection is one in-place O(N) pass with no allocation, no sort, and no per-cluster name clone, which the H3/H4 measurement showed was the decisive single-thread win (694 → 414 ns); (3) the deterministic first-cluster tie-break is free and testable, whereas per-thread tie spreading (Step 7) measured as a net regression and was reverted. If the chosen cluster's `try_increment` loses the CAS race (a sibling took the slot first), we rescan rather than return `Busy`, so a free cluster is never skipped (INC-3).

## Part 3: Waiting for a slot

Implemented `acquire_timeout` and `queued` with a per-group `tokio::sync::Notify`.

- `try_acquire_now` is a shared helper: admit immediately or return `Ok(None)` when full. `try_acquire` maps `None` → `Busy`; `acquire_timeout` loops on it.
- Waiters register via a RAII `WaiterGuard` (`waiters: AtomicU64` per group) that deregisters on drop, so a cancelled future leaves the queue.
- Lost-wakeup safety: the waiter re-checks for a free slot after registering (double-check), and `Notify`'s self-arming permit covers the window before `.await`.
- `release` calls `notify_one()` after `decrement`, waking one waiter per freed slot — prompt, and no thundering herd.
- `queued(group)` reads the group's `waiters` counter; unknown group returns 0.

Result: `tests/waiting.rs` 6/6 green (immediate, unknown-group, release-wakeup, timeout, cancel-leaves-queue, no lost wakeups under 200 callers).

## Before shipping, I would still want

- **Tie-break is deterministic-first, not round-robin.** README leaves ties unspecified, so this is compliant, but if strict rotation is ever required it is a deliberate change (Step 7's per-thread spread measured as a regression and was reverted).
- **Probabilistic concurrency tests.** INC-1/INC-3 reproductions rely on barrier-synchronized contention; they reproduce the races but are not 100% deterministic. The bonus (INC-5/INC-6) tests close this with a `#[doc(hidden)] pub async fn reconcile_with_hook` seam.
- **`reconcile_with_hook` is a public-surface addition.** It exists solely to make the reconcile window deterministically testable; it is `#[doc(hidden)]` but still part of the public API. Flagging for review.
- **`/16` is 2.4× the starter, not the 3× target.** The residual is the shared `running` CAS reservation (H11), which is load-bearing for INC-1's atomic check-then-act. Closing the gap would require relaxing exact least-loaded or the shared counter.
- **Post-bonus regression is accepted.** INC-6's reload fix restored `Vec<Arc<ClusterState>>` (for cross-reload state reuse), undoing H14's contiguous `Vec<ClusterState>`: `/1` 73 → 81 ns, `/16` 1.98 → 2.11 µs. Accepted as the price of correct `reload`; the index-based `Permit` still avoids per-acquire `Arc::clone` and per-release `Arc` drop.
- **Part 4 is a design proposal, not implemented.** The 6-pod scaling is a static-budget-partition design with an off-path rebalancer; no code exists for it.

## Further optimization hypotheses (Part 2, cont.)

Baseline after borrow-in-place (Step 3): `/1` 161 ns · 6.19 Melem/s, `/4` 1.57 µs · 2.55 Melem/s, `/16` 5.22 µs · 3.06 Melem/s. Single-thread is fast (~4.8× the starter) but `/16` scales negatively → contention. Target: 3× starter `/16` ≈ 10.05 Melem/s.

- **H7 — `std::sync::RwLock` read is a shared RMW.** `group_arc()` takes a `RwLock` read on every acquire AND release; all 16 threads bump one reader-count atomic (cache-line bouncing). Fix: `arc_swap::ArcSwap` for the groups map — `load()` is a lock-free pointer read. *Status: to test.*

- **H8 — `Arc<Group>` clone per lookup.** `group_arc()` clones the `Arc<Group>` (a `fetch_add` on the shared group's refcount) on the hot path. Fix: hot paths borrow `&Group` from the `load()` guard; clone only in the cold `acquire_timeout` path (the `WaiterGuard` needs an owned `Arc`). *Status: to test.*

- **H9 — `notify_one()` with zero waiters is a wasted RMW.** `release()` calls `notify_one()` unconditionally; with no parked waiters it still bumps the `Notify` atomic. Fix: `if waiters.load(Relaxed) > 0 { notify_one() }` (safe: the waiter re-checks for a free slot AFTER registering). *Status: to test.*

- **H10 — per-acquire `vec![false; N]` heap allocation.** `try_acquire_now` allocates the `tried` buffer every call, even when the first scan admits immediately. Fix: stack array / bitmask, or defer allocation until the first `AtCapacity` fall-through. *Status: to test (minor).*

- **H11 — selection scan reads `available()` × N clusters.** Read-only `Relaxed` loads; no RMW, but touches shared cache lines. Predicted negligible next to H7–H9. *Status: to test.*

## Step 4 results (H7–H9 confirmed)

After `arc-swap` + borrow-in-place + notify-skip (commit `521e3fe`):

| bench | before | after | throughput |
| --- | --- | --- | --- |
| `/1`  | 161 ns  | 144 ns   | 6.19 → 6.93 Melem/s |
| `/4`  | 1.57 µs | 0.685 µs | 2.55 → 5.84 Melem/s |
| `/16` | 5.22 µs | 2.07 µs  | 3.06 → 7.71 Melem/s |

- **H7 CONFIRMED** — the `RwLock` read was a real shared RMW; `/4` and `/16` both improved ~2.3×.
- **H8 CONFIRMED** — removing the `Arc<Group>` clone from the hot path helped.
- **H9 CONFIRMED** — notify-skip removed a per-release RMW.
- No hypothesis refuted this round. Target remains 3× starter `/16` ≈ 10.05 Melem/s (now at 7.71, ~77%).

New hypotheses surfaced while reading the post-Step-4 hot path:

- **H12 — per-acquire heap allocations + pool `Arc` clone.** `try_acquire_now` allocates `group.to_string()` and `cluster.name.clone()` (two `String` allocations) and does `Arc::clone(self)` (a shared pool-refcount `fetch_add`) for every admitted permit. Fix: `Permit` holds `Arc<Group>` + `Arc<ClusterState>`; `cluster()` returns `&state.name`. *Status: to test (Step 5).*

- **H13 — release does an O(N) name scan.** `release` runs `clusters.iter().find(|c| c.name == cluster)` (String compares) per release. Fix: with `Permit` holding `Arc<ClusterState>`, release decrements directly (O(1)) — no scan, no group lookup. *Status: to test (Step 5).*

## Step 5 results (H10 confirmed; H12/H13 single-thread only)

After zero-alloc O(1) acquire/release (commit `2645e17`):

| bench | before   | after   | throughput |
| --- | --- | --- | --- |
| `/1`  | 144 ns   | 93.4 ns | 6.93 → 10.71 Melem/s |
| `/4`  | 0.685 µs | 0.70 µs | 5.84 → 5.72 Melem/s |
| `/16` | 2.07 µs  | 2.17 µs | 7.71 → 7.38 Melem/s |

- **H10 CONFIRMED** — dropping the `vec![false; N]` buffer, the two per-acquire `String` clones, and the pool `Arc` clone cut the single-thread hot path 144 → 93.4 ns (+54% throughput).
- **H12/H13 PARTIAL — mostly refuted for multi-thread.** Removing the allocations helped `/1` but `/4` and `/16` are flat-to-slightly-slower. Lesson (same as Step 2's mutex removal): single-thread micro-costs do not predict 16-thread behavior. The multi-thread bottleneck is contention, not allocation.

**H11 remains the open bottleneck** — `running` CAS contention in `try_increment`/`decrement` when many threads target the same least-loaded cluster.

## Step 6 results (H11 sub: admissions fetch_add)

Replaced the admissions `fetch_update(checked_add)` CAS loop with a single
`fetch_add(1, Relaxed)` + `prev == u64::MAX` overflow check (commit `59489c5e`).
`fetch_add` is one hardware RMW (no retry under contention) and returns the
previous value, so overflow is still detected.

| bench | before  | after   | throughput |
| --- | --- | --- | --- |
| `/1`  | 93.4 ns | 80.4 ns | 10.71 → 12.44 Melem/s |
| `/4`  | 0.70 µs | 0.66 µs | 5.72 → 6.02 Melem/s |
| `/16` | 2.17 µs | 1.98 µs | 7.38 → 8.07 Melem/s |

- **CONFIRMED** — the admissions CAS retry loop was a real contention term. Removing it gained ~9% on `/16` and ~16% on `/1`.
- `/16` is now 8.07 Melem/s = 2.41× starter (target 3× = 10.05 Melem/s). The remaining gap is the least-loaded scan (reads of `running`) plus the `try_increment` CAS reservation — both fundamental to exact least-loaded + a shared running counter.

## Step 7 results (H11 sub: tie-break spread — REFUTED, reverted)

Hypothesis: every concurrent acquirer scans clusters in the same fixed order and
picks the FIRST at max `available()`, so on a tie all threads converge on one
cluster and serialize on its `running` CAS. Spreading the tie-break per-thread
(offset by hashed thread id) was expected to distribute the herd.

Attempted (commit `5b69bbf`), measured, then REVERTED (commit `730404f`):

| bench | before                | with spread           | Δ |
| --- | --- | --- | --- |
| `/1`  | 80.4 ns · 12.44 Melem/s | 95.3 ns · 10.49 Melem/s | −17% throughput |
| `/4`  | 0.66 µs · 6.02 Melem/s  | 0.74 µs · 5.39 Melem/s  | −13% |
| `/16` | 1.98 µs · 8.07 Melem/s  | 2.55 µs · 6.26 Melem/s  | −22% |

- **REFUTED.** Per-call overhead (thread-local read + modulo + bounds-checked
  index) cost more than the herd spread saved — even `/1` regressed 17%, which
  contention-spreading cannot explain. The herd on `running` CAS is cheaper than
  a per-call index rotation.
- **Determinism note:** the exact tie-break was never an original requirement
  (README says "least-loaded"; ties are unspecified). We reverted anyway because
  the change was a net regression, so the deterministic-first tie-break is
  preserved and no determinism was lost.

## Further optimization hypotheses (Part 2, cont. 2)

- **H14 — drop `Arc<ClusterState>` via index-based `Permit`.** Replace `Group.clusters: Vec<Arc<ClusterState>>` with `Vec<ClusterState>` and `Permit { group: Arc<Group>, index: usize }`. `release` becomes `group.clusters[index].decrement()`. Removes the per-acquire `Arc::clone(&clusters[i])` plus per-release `Arc` drop (2 refcount RMWs/iter under the herd) and improves cache locality (contiguous states vs scattered heap allocs). `Arc<Group>` stays — the `Permit` must survive `reload` and reach the group's `Notify`. Expected: small `/16` gain, `/1` ~flat. **Unvalidated.**
- **H15 — replace `running` CAS with a tokio primitive (`Semaphore`).** Hypothesis: `Semaphore::try_acquire` is cheaper than our `compare_exchange_weak` loop. Prior: tokio's `Semaphore` `try_acquire` is itself a `compare_exchange`/atomic-RMW loop on a shared permit counter, so contention is unchanged; it only adds `set_max_running`-lowering (unsafe `forget_permits`) and `reconcile` complications. To be validated by a contention micro-bench (raw CAS vs `Semaphore`). **Unvalidated.**

## Step 8 results (H14 confirmed; H15 refuted)

**H14 (index-based Permit) — CONFIRMED, marginal on multi-thread.** `Vec<ClusterState>` + `Permit { group: Arc<Group>, index: usize }` (commit `a5da852`):

| bench | before  | after    | throughput |
| --- | --- | --- | --- |
| `/1`  | 80.4 ns | 73.2 ns  | 12.44 → 13.66 Melem/s (+9.8%) |
| `/4`  | 0.66 µs | 0.655 µs | 6.02 → 6.10 Melem/s (+1.4%) |
| `/16` | 1.98 µs | 1.975 µs | 8.07 → 8.10 Melem/s (+0.4%) |

Removing the `Arc<ClusterState>` clone + drop (2 refcount RMWs/iter) paid off on `/1` but barely moved `/16` — same lesson as Steps 2/5: single-thread wins do not translate to the contended 16-thread path. The `/16` floor is the `running` CAS (H11), which is load-bearing (INC-1 atomic check-then-act).

> Post-bonus: INC-6 reverted `Vec<ClusterState>` → `Vec<Arc<ClusterState>>`, so the final `/1` is 81 ns, not the 73 ns above — see the Part 2 table and the Bonus section.

**H15 (Semaphore vs CAS) — REFUTED.** Contention micro-bench, 8 threads: raw `AtomicU64` CAS loop 687 ns · 11.64 Melem/s vs `tokio::sync::Semaphore` try_acquire+drop 1.75 µs · 4.58 Melem/s (~2.5× slower). A tokio `Semaphore` hits the same shared atomic and adds `Permit` alloc + waitlist bookkeeping on top. No primitive dodges counter contention.

## Further optimization directions (requires research)

The multi-thread gap is contention on the shared `running` counter, not algorithmic waste. Closing it toward the single-thread 9.6× means restructuring away from shared mutable state rather than micro-optimizing the current design. These are speculative and none are yet measured — *requires research*:

- **Share-nothing admission.** Give each worker (or query slot) its own per-cluster slot counter so acquire/release never touch a shared cache line; the global `running` becomes an aggregate read on `available()`/metrics instead of the admission primitive. This is the largest potential win but is a redesign of the `AdmissionControl` internals *and* the public `reconcile`/`reload` semantics.
- **Thread-per-core runtime + CPU pinning.** Pin workers to cores (`core_affinity`, or a thread-per-core runtime) so a worker's counter stays in its own L1/L2. Combined with share-nothing, this removes the cross-core cache-line bouncing that dominates `/16`. Requires an explicit thread/runtime model instead of `tokio`'s work-stealing default.
- **More careful allocation on the hot path.** The hot path is already allocation-free (index-based `Permit`, no `Vec`/`String` per acquire). Remaining candidates are a `Permit` slab/arena or a fixed per-thread cache — marginal (single-digit-percent at most), and only meaningful once contention is gone.

## Part 4: Scaling to 6 pods

**What the cap actually is.** `max_running = 40` is a proxy for "keep the cluster in its efficient regime", not a hard invariant. The real objective is QoS: keep concurrency below the point where latency degrades. Across pods the guarded quantity is the *sum* Σ rᵢ ≤ 40 (per-pod enforcement gives ≤ 240). The counter is ephemeral — queries die with their pod — so durability is not required.

**Design: static budget partition + slow rebalancer.** Split the 40-slot budget into per-pod quotas qᵢ with Σ qᵢ = 40 (e.g. 7,7,7,7,6,6), enforced by the existing local `try_increment`/`max_running` path via `set_max_running`. The hot path is unchanged: a ~73 ns lock-free CAS, no cross-pod coordination, no network round-trip. A control-plane rebalancer (off the hot path) adjusts qᵢ on pod join/leave or persistent skew, one `set_max_running` per rebalance.

**Hot-path cost:** zero added — the invariant Σ rᵢ ≤ Σ qᵢ = 40 holds locally, so no coordination is needed per query.

**Failure modes.**
- *Pod dies holding slots:* nothing leaks — its in-flight queries die with it, and the next rebalance cycle redistributes its share; no lease/TTL needed.
- *Network partition:* the cap holds for free (Σ rᵢ ≤ Σ qᵢ = 40 is a local invariant); only the rebalancer stalls, so skew is not corrected until the partition heals.

**Deliberately not built:** a centralized counter (Redis/etcd — ~1000× hot-path cost and couples gateway availability to the store), consensus on the hot path, durable admission state (the counter is ephemeral), and exact global fairness (utilization under skew is bounded, not eliminated).

**Trade-off.** Exact Σ qᵢ = 40 matches the README ("at most"). If the cluster degrades gracefully past 40 (soft knee), a statistical slack Σ qᵢ = 40·s recovers skew utilization at the price of occasional over-admission — a product decision driven by the cluster's latency curve, not a distributed-systems one.

## Bonus (INC-5, INC-6)

- **INC-5 reconcile drift:** `reconcile` applied the engine count as a blind overwrite, clobbering concurrent acquire/release. Fixed by applying the *drift* as an atomic delta via `running.fetch_update`, so concurrent CAS increments/decrements compose with the correction. Deterministic test via a `#[doc(hidden)] pub async fn reconcile_with_hook` seam — the window between `fetch().await` resolving and the store has no await point, so a barrier alone cannot force the interleaving without probabilistic timing.
- **INC-6 reload reset:** `reload` rebuilt fresh `ClusterState`, resetting `running` and letting in-flight permits decrement a detached counter. Fixed by reusing the existing `Arc<ClusterState>` for clusters present in both configs (only `max_running` updated); fresh state only for new clusters. `try_acquire` stays lock-free.

## Dependencies (the allowed non-std crates)

- `thiserror` — per-function error enums (checked-arithmetic overflow/underflow, unknown group/cluster) with `#[derive(Error)]`; keeps the public API stable by bridging private `Result` types to the unchanged public signatures.
- `arc-swap` — replaces the group-map `RwLock` with a lock-free read (copy-on-write swap on `reload`). The group map is read on every acquire/release; `RwLock` read was a contended shared RMW. `arc-swap::load()` is a single relaxed atomic load with no reader-count bounce.

## Reviewer guide (how to navigate)

- `src/lib.rs` — the whole implementation: `AdmissionControl` trait (compile-time API contract), per-function `thiserror` enums, `ClusterState`/`Group`/`ClusterPool`, `try_acquire`/`try_acquire_now` (lock-free least-loaded), `acquire_timeout`/`queued` (Part 3), `reload`/`reconcile` (bonus), and a `#[cfg(feature = "bench")] pub mod bench` seam.
- `tests/` — `incidents.rs` (4 root-cause reproductions), `incidents_controls.rs` (negative controls), `behavior.rs` (selection + metric invariants), `optional.rs` (API coverage), `bonus.rs` (deterministic INC-5/INC-6), plus the original `smoke.rs`/`waiting.rs`.
- `benches/` — `admission.rs` (Part 2 throughput), `bottlenecks.rs` + `internals.rs` (hypothesis micro-benches H1–H15, behind feature `bench`).
- `NOTES.md` — this file: root causes, bench log with every successful and unsuccessful optimization step, and the Part 4 design.

## HUMAN NOTE

This exercise was completed by an AI harness (Porfiry Petrovich — an opencode orchestrator with tiered subagents) under human direction, not by a solo engineer. The harness's workflow: form a hypothesis, write a test that confirms/refutes it, run it, measure, and record *both* wins and refutations.

- **Cost:** $5.68 for ~93,604,689 tokens across the session (cheap tier). Estimated on Claude Opus 5.5 ($4/M input, $20/M output): ≈ $599 at an ~85/15 input/output split (range $374–$1,872 by split). No human hand-wrote the code beyond steering.
- **History:** this branch (`main`) was restructured *post factum* into a few clean, reviewable commits containing only the final results. The full, noisy per-step history — every hypothesis, benchmark, and reverted experiment — is preserved on the `dev` branch.
- **Bonus (reconcile/reload) was done autonomously** by the harness without human intervention, for demonstration; it is documented above and tested in `tests/bonus.rs`.
