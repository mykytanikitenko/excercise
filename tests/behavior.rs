//! Behavioral invariants of the admission pool, locked in ahead of the Part 2
//! hot-path optimization. These guard the *semantics* of least-loaded selection
//! and the admissions metric so a perf change cannot silently alter behavior.

use std::sync::Arc;

use admission::{ClusterConfig, ClusterPool, PoolConfig};

fn pool(clusters: &[(&str, u64)]) -> Arc<ClusterPool> {
    ClusterPool::new(PoolConfig::default().group(
        "g",
        clusters
            .iter()
            .map(|(name, max)| ClusterConfig::new(*name, *max))
            .collect(),
    ))
}

/// The core policy: `try_acquire` keeps admitting to the cluster with the most
/// free capacity until loads equalize. `a` is much smaller, so a burst of
/// acquires must keep filling `b`, leaving `a` untouched.
#[test]
fn least_loaded_cluster_is_selected() {
    let pool = pool(&[("a", 1), ("b", 10)]);
    let held: Vec<_> = (0..5).map(|_| pool.try_acquire("g").unwrap()).collect();
    assert_eq!(
        pool.running("g", "a"),
        Some(0),
        "smaller `a` must stay idle while `b` has room"
    );
    assert_eq!(pool.running("g", "b"), Some(5));
    assert!(held.iter().all(|p| p.cluster() == "b"));
}

/// Least-loaded over *equal* clusters must spread the load, not greedily fill one.
#[test]
fn selection_spreads_across_equal_clusters() {
    let pool = pool(&[("a", 10), ("b", 10)]);
    let _held: Vec<_> = (0..6).map(|_| pool.try_acquire("g").unwrap()).collect();
    assert_eq!(pool.running("g", "a"), Some(3));
    assert_eq!(pool.running("g", "b"), Some(3));
}

/// `admissions()` is an exact cumulative counter: one per successful acquire,
/// never decremented by release, and zero for a cluster that never admitted.
#[test]
fn admissions_counter_is_exact() {
    let pool = pool(&[("a", 10)]);
    let held: Vec<_> = (0..7).map(|_| pool.try_acquire("g").unwrap()).collect();
    assert_eq!(pool.admissions("g", "a"), 7);

    for permit in held {
        permit.release();
    }
    assert_eq!(
        pool.admissions("g", "a"),
        7,
        "release must not decrement admissions"
    );
    assert_eq!(pool.admissions("g", "nonexistent"), 0);
}
