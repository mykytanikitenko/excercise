//! Bonus-part regression tests: INC-5 (reconcile drift under load) and INC-6
//! (reload resets counters / runs above cap).
//!
//! INC-5 is proven with a *deterministic* interleaving: `reconcile_with_hook`
//! injects a concurrent acquire/release into the exact window between measuring
//! the drift and applying it, so the test does not depend on thread scheduling.

use std::sync::{Arc, Mutex};

use admission::{AcquireError, ClusterConfig, ClusterPool, Permit, PoolConfig};

fn pool(clusters: &[(&str, u64)]) -> Arc<ClusterPool> {
    ClusterPool::new(PoolConfig::default().group(
        "g",
        clusters
            .iter()
            .map(|(name, max)| ClusterConfig::new(*name, *max))
            .collect(),
    ))
}

/// INC-5: a concurrent *acquire* that lands after the engine count is read but
/// before the correction is applied must be preserved, not clobbered. Final
/// `running` is the true count (engine 5 + the new query 1 = 6), not the stale
/// engine count (5).
#[tokio::test]
async fn reconcile_preserves_concurrent_acquire() {
    let pool = pool(&[("a", 100)]);
    assert_eq!(pool.running("g", "a"), Some(0));

    let held: Arc<Mutex<Option<Permit>>> = Arc::new(Mutex::new(None));
    {
        let held = Arc::clone(&held);
        let pool_for_hook = Arc::clone(&pool);
        pool.reconcile_with_hook(
            "g",
            "a",
            || async { 5_u64 }, // engine reports 5 running (drift +5)
            move || {
                // Concurrent admit, forced into the drift-application window.
                *held.lock().unwrap() = Some(pool_for_hook.try_acquire("g").unwrap());
            },
        )
        .await;
    }

    // True count = engine(5) + concurrent acquire(1) = 6, not 5.
    assert_eq!(
        pool.running("g", "a"),
        Some(6),
        "concurrent acquire must be preserved on top of the drift"
    );

    // Releasing the concurrently-held permit leaves exactly the drift.
    held.lock().unwrap().take().unwrap().release();
    assert_eq!(pool.running("g", "a"), Some(5));
}

/// INC-5: the same guarantee for a concurrent *release* landing in the window.
#[tokio::test]
async fn reconcile_preserves_concurrent_release() {
    let pool = pool(&[("a", 100)]);
    let mut held: Vec<Permit> = (0..3).map(|_| pool.try_acquire("g").unwrap()).collect();
    assert_eq!(pool.running("g", "a"), Some(3));

    // Move one permit into the hook; release it during the correction window.
    let releasing = held.pop().unwrap();
    pool.reconcile_with_hook(
        "g",
        "a",
        || async { 5_u64 }, // engine reports 5 (drift +2)
        move || releasing.release(),
    )
    .await;

    // True count = engine(5) - concurrent release(1) = 4, not 5.
    assert_eq!(
        pool.running("g", "a"),
        Some(4),
        "concurrent release must be preserved beneath the drift"
    );

    drop(held); // release the remaining 2: only the +2 drift remains.
    assert_eq!(pool.running("g", "a"), Some(2));
}

/// INC-6: reload must preserve `running` (and `admissions`) for a persistent
/// cluster and must NOT reset the counter to zero. The still-at-cap cluster must
/// refuse over-admission, and in-flight permits (held via the old group) must
/// decrement the SAME counter the new admissions increment.
#[test]
fn reload_preserves_running_and_does_not_exceed_cap() {
    let pool = pool(&[("a", 2)]);
    let held: Vec<Permit> = (0..2).map(|_| pool.try_acquire("g").unwrap()).collect();
    assert_eq!(pool.running("g", "a"), Some(2));
    assert_eq!(pool.admissions("g", "a"), 2);

    // Same cluster, same cap. The buggy `build_groups` resets running to 0 here.
    pool.reload(PoolConfig::default().group("g", vec![ClusterConfig::new("a", 2)]));

    assert_eq!(pool.running("g", "a"), Some(2), "running must survive reload");
    assert_eq!(pool.admissions("g", "a"), 2, "admissions must survive reload");

    // Still at cap: the gateway must not over-admit.
    assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));

    // In-flight permits held by the OLD group decrement the preserved counter.
    drop(held);
    assert_eq!(pool.running("g", "a"), Some(0));
    assert!(pool.try_acquire("g").is_ok());
}

/// INC-6: reload keeps persistent clusters, adds new clusters with fresh state,
/// and drops removed clusters.
#[test]
fn reload_adds_new_cluster_and_drops_removed() {
    let pool = pool(&[("a", 10), ("b", 10)]);
    let held = pool.try_acquire("g").unwrap();
    assert_eq!(held.cluster(), "a", "least-loaded tie routes to the first cluster");
    assert_eq!(pool.running("g", "a"), Some(1));

    let config = PoolConfig::default().group(
        "g",
        vec![ClusterConfig::new("a", 20), ClusterConfig::new("c", 5)],
    );
    pool.reload(config);

    assert_eq!(
        pool.running("g", "a"),
        Some(1),
        "persistent cluster keeps its running count"
    );
    assert_eq!(pool.running("g", "c"), Some(0), "new cluster starts empty");
    assert_eq!(pool.running("g", "b"), None, "removed cluster is gone");
}
