//! Negative controls for the incident hypotheses (Part 1).
//!
//! A root-cause hypothesis is only correct if it is *specific*: the failure must
//! require the hypothesized condition and nothing else. Each control runs the
//! hypothesized trigger ABSENT and asserts correct behavior.
//!
//! These tests must PASS on the starter (buggy) code. A control that FAILS means
//! its hypothesis is wrong (the bug is broader than claimed), so the analysis
//! must be revisited before writing a fix.

use std::sync::Arc;

use admission::{AcquireError, ClusterConfig, ClusterPool, PoolConfig};

fn pool(clusters: &[(&str, u64)]) -> Arc<ClusterPool> {
    ClusterPool::new(PoolConfig::default().group(
        "g",
        clusters
            .iter()
            .map(|(name, max)| ClusterConfig::new(*name, *max))
            .collect(),
    ))
}

/// INC-1 control — the counter is exact without concurrency.
///
/// Hypothesis: `try_increment`'s load-then-store race over-admits and, after
/// lost updates, underflows the counter into a permanent wedge. If the counter
/// were also broken serially, this control fails.
#[test]
fn sequential_round_trips_keep_counter_exact() {
    let pool = pool(&[("trino-3", 4)]);
    for _ in 0..1_000 {
        let permit = pool.try_acquire("g").unwrap();
        permit.release();
    }
    assert_eq!(pool.running("g", "trino-3"), Some(0));

    let _held: Vec<_> = (0..4).map(|_| pool.try_acquire("g").unwrap()).collect();
    assert_eq!(pool.running("g", "trino-3"), Some(4));
    assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));
}

/// INC-2 control — lowering capacity is harmless while it stays at/above running.
///
/// Hypothesis: the panic/`Busy` comes from `available()` underflowing only when
/// `running > max_running`. If any `set_max_running` were broken, this control
/// fails.
#[test]
fn lowering_capacity_above_running_is_harmless() {
    let pool = pool(&[("a", 40)]);
    let _held: Vec<_> = (0..10).map(|_| pool.try_acquire("g").unwrap()).collect();
    assert_eq!(pool.running("g", "a"), Some(10));

    pool.set_max_running("g", "a", 20); // still >= running(10)

    let _more: Vec<_> = (0..10).map(|_| pool.try_acquire("g").unwrap()).collect();
    assert_eq!(pool.running("g", "a"), Some(20));
    assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));
}

/// INC-3 control — serial least-loaded routing never returns `Busy` while a slot is free.
///
/// Hypothesis: the `Busy`-with-free-capacity bug is the concurrency race plus
/// `try_acquire` giving up after one candidate. If routing were broken even
/// serially (e.g. `Busy` while a sibling has a free slot), this control fails.
#[test]
fn sequential_routing_uses_distinct_clusters_without_busy() {
    let pool = pool(&[("a", 1), ("b", 1)]);

    // Two callers, two slots: both must be admitted, onto different clusters.
    // We do NOT assume which cluster is picked first — least-loaded tie-breaking
    // is arbitrary, but it must still spread across distinct clusters.
    let first = pool.try_acquire("g").unwrap();
    let second = pool.try_acquire("g").unwrap();
    assert_ne!(
        first.cluster(),
        second.cluster(),
        "serial callers against two free slots must land on distinct clusters"
    );

    // Now genuinely full: the next caller must get Busy (correct behavior).
    assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));
}

/// INC-4 control — an explicit `release` returns the slot.
///
/// Hypothesis: only an *abandoned* permit leaks, because `Permit` has no `Drop`.
/// If `release` itself were broken, this control fails.
#[test]
fn explicit_release_returns_the_slot() {
    let pool = pool(&[("a", 1)]);
    let permit = pool.try_acquire("g").unwrap();
    permit.release();
    assert_eq!(pool.running("g", "a"), Some(0));
    assert!(pool.try_acquire("g").is_ok());
}
