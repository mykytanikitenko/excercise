//! Regression tests for the four production incidents (Part 1).
//!
//! Each test is written to FAIL on the starter `src/lib.rs` and pass once the
//! corresponding bug is fixed. They are the "reproduce" step; the fixes are not
//! applied here.
//!
//! | Incident | Test(s)                                          | Root cause it pins |
//! |----------|--------------------------------------------------|--------------------|
//! | INC-1    | `a_single_slot_is_never_granted_twice_concurrently`, `running_count_recovers_after_concurrent_traffic` | non-atomic `try_increment` (cap exceeded) + counter underflow/wrap (wedge) |
//! | INC-2    | `lowering_capacity_while_busy_must_not_panic_or_wedge_the_group` | `available()` unsigned underflow + giving up after one candidate |
//! | INC-3    | `busy_is_not_returned_while_free_capacity_exists` | `try_acquire` tries one candidate and returns `Busy` instead of trying the next |
//! | INC-4    | `dropping_a_permit_returns_its_slot`             | `Permit` has no `Drop`, so an abandoned slot is leaked |

use std::sync::{Arc, Barrier};
use std::thread;

use admission::{ClusterConfig, ClusterPool, PoolConfig};

/// Build a pool with a single group `g` containing the given `(name, max_running)` clusters.
fn pool(clusters: &[(&str, u64)]) -> Arc<ClusterPool> {
    ClusterPool::new(PoolConfig::default().group(
        "g",
        clusters
            .iter()
            .map(|(name, max)| ClusterConfig::new(*name, *max))
            .collect(),
    ))
}

/// INC-1 — cap exceeded.
///
/// Two callers race for a single slot. The starter `try_increment` is a
/// load-then-store (`running.load` ... `running.store(current + 1)`), not a
/// compare-and-swap, so both callers can observe `running == 0`, both pass the
/// `current >= max_running` check, and both are admitted: the cap is exceeded.
///
/// The two barriers force both callers to attempt admission before either
/// releases, so a correct implementation must hand out exactly one permit.
#[test]
fn a_single_slot_is_never_granted_twice_concurrently() {
    for _ in 0..20_000 {
        let pool = pool(&[("trino-3", 1)]);
        let start = Arc::new(Barrier::new(3));
        let done = Arc::new(Barrier::new(3));

        let handles: Vec<_> = (0..2)
            .map(|_| {
                let pool = Arc::clone(&pool);
                let start = Arc::clone(&start);
                let done = Arc::clone(&done);
                thread::spawn(move || {
                    start.wait();
                    // Hold the permit across `done` so the slot is still occupied
                    // when the other caller attempts admission.
                    let permit = pool.try_acquire("g");
                    done.wait();
                    permit
                })
            })
            .collect();

        start.wait();
        done.wait();
        let granted = handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .filter(|r| r.is_ok())
            .count();

        assert_eq!(
            granted, 1,
            "max_running=1 cluster admitted {granted} concurrent callers (cap exceeded)"
        );
    }
}

/// INC-1 — wedged.
///
/// When `try_increment` loses an update, the `running` counter ends up lower
/// than the number of permits actually handed out. Every permit is released
/// exactly once, so after enough lost updates `running` underflows past zero
/// (wrapping to `u64::MAX`). From then on `available()` is corrupt and every
/// `try_acquire` returns `Busy`, even though the cluster is idle.
///
/// After a burst of concurrent acquire/release, the counter must return to
/// exactly zero and the pool must keep admitting.
#[test]
fn running_count_recovers_after_concurrent_traffic() {
    let pool = pool(&[("trino-3", 4)]);
    const WORKERS: usize = 8;
    const ITERS: u64 = 10_000;

    let start = Arc::new(Barrier::new(WORKERS + 1));
    let handles: Vec<_> = (0..WORKERS)
        .map(|_| {
            let pool = Arc::clone(&pool);
            let start = Arc::clone(&start);
            thread::spawn(move || {
                start.wait();
                for _ in 0..ITERS {
                    if let Ok(permit) = pool.try_acquire("g") {
                        permit.release();
                    }
                }
            })
        })
        .collect();

    start.wait();
    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(
        pool.running("g", "trino-3"),
        Some(0),
        "running count must return to zero once every permit is released"
    );

    let next = pool.try_acquire("g");
    assert!(
        next.is_ok(),
        "pool must admit after all permits are released (wedged as {:?})",
        next.err()
    );
}

/// INC-2 — capacity cut.
///
/// The operator lowers `max_running` below the live running count. `available()`
/// computes `max_running - running`, which underflows when `running > max_running`:
/// a debug build panics, a release build wraps to a huge number. The wrapped
/// cluster then wins least-loaded `pick`, and when its `try_increment` fails the
/// gateway returns `Busy` without trying the idle sibling cluster.
#[test]
fn lowering_capacity_while_busy_must_not_panic_or_wedge_the_group() {
    let pool = pool(&[("a", 40), ("b", 10)]);

    // Fill the whole group to its cap so `a` is genuinely at 40 running queries.
    // (The least-loaded picker *spreads* across clusters; it does not greedily
    // fill one, so we fill the full 50-slot capacity and then free `b`.)
    let mut held_a: Vec<_> = Vec::new();
    let mut held_b: Vec<_> = Vec::new();
    for _ in 0..50 {
        let permit = pool.try_acquire("g").unwrap();
        if permit.cluster() == "b" {
            held_b.push(permit);
        } else {
            held_a.push(permit);
        }
    }
    assert_eq!(held_a.len(), 40);
    assert_eq!(held_b.len(), 10);
    assert_eq!(pool.running("g", "a"), Some(40));
    assert_eq!(pool.running("g", "b"), Some(10));

    // Operator cuts capacity below the live running count while busy.
    pool.set_max_running("g", "a", 10);

    // `b`'s queries finish, leaving it idle with 10 free slots; `held_a` keeps
    // `a` pinned at 40 running (now over its new cap of 10).
    for permit in held_b {
        permit.release();
    }
    assert_eq!(pool.running("g", "b"), Some(0));

    // Must not panic (debug underflow in `available` for `a`: 10 - 40) and must
    // still admit to the idle `b`. The starter code panics in debug, and in
    // release returns Busy because the wrapped `a` candidate wins `pick` and its
    // `try_increment` fails.
    let result = pool.try_acquire("g");
    assert!(
        result.is_ok(),
        "capacity cut must not panic or return Busy while another cluster is idle; got {:?}",
        result.err()
    );
    assert_eq!(result.unwrap().cluster(), "b");

    drop(held_a);
}

/// INC-3 — busy with free capacity.
///
/// Under load, two callers snapshot the same least-loaded cluster, one wins the
/// increment, and the loser is told `Busy` — even though the sibling cluster is
/// still free. `try_acquire` must keep trying clusters, not fail after the first
/// candidate loses the race.
#[test]
fn busy_is_not_returned_while_free_capacity_exists() {
    for _ in 0..20_000 {
        let pool = pool(&[("a", 1), ("b", 1)]);
        let start = Arc::new(Barrier::new(3));
        let done = Arc::new(Barrier::new(3));

        let handles: Vec<_> = (0..2)
            .map(|_| {
                let pool = Arc::clone(&pool);
                let start = Arc::clone(&start);
                let done = Arc::clone(&done);
                thread::spawn(move || {
                    start.wait();
                    let permit = pool.try_acquire("g");
                    done.wait();
                    permit
                })
            })
            .collect();

        start.wait();
        done.wait();
        let granted = handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .filter(|r| r.is_ok())
            .count();

        assert_eq!(
            granted, 2,
            "two callers against two free slots got a Busy (only {granted} admitted)"
        );
    }
}

/// INC-4 — slots never recovered.
///
/// A client that times out or disconnects drops the future — and with it the
/// `Permit` — without calling `release`. `Permit` has no `Drop`, so the slot is
/// leaked and the group stays at reduced capacity until the gateway restarts.
#[test]
fn dropping_a_permit_returns_its_slot() {
    let pool = pool(&[("a", 1)]);
    let permit = pool.try_acquire("g").unwrap();
    assert_eq!(pool.running("g", "a"), Some(1));

    drop(permit);

    assert_eq!(
        pool.running("g", "a"),
        Some(0),
        "dropping a permit must return its slot, or an outage leaks capacity until restart"
    );
    assert!(
        pool.try_acquire("g").is_ok(),
        "pool must admit again after a dropped permit"
    );
}
