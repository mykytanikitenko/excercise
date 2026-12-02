//! Optional extra coverage of the public API surface — admin ops, group
//! isolation, reload/reconcile, and sentinel returns. None of these are tied to
//! a specific incident; they round out the contract so a future refactor cannot
//! silently regress an untested corner.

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

/// Raising capacity must admit more than the old cap.
#[test]
fn set_max_running_raises_capacity() {
    let pool = pool(&[("a", 1)]);
    let _held = pool.try_acquire("g").unwrap();
    assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));

    pool.set_max_running("g", "a", 2);
    let _second = pool.try_acquire("g").unwrap();
    assert_eq!(pool.running("g", "a"), Some(2));
}

/// Zero capacity rejects everything.
#[test]
fn set_max_running_zero_rejects_all() {
    let pool = pool(&[("a", 5)]);
    pool.set_max_running("g", "a", 0);
    assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));
}

/// Groups share nothing: exhausting one leaves the other untouched.
#[test]
fn groups_are_isolated() {
    let config = PoolConfig::default()
        .group("g1", vec![ClusterConfig::new("a", 2)])
        .group("g2", vec![ClusterConfig::new("a", 3)]);
    let pool = ClusterPool::new(config);

    let _a = pool.try_acquire("g1").unwrap();
    let _b = pool.try_acquire("g1").unwrap();
    assert_eq!(pool.try_acquire("g1").err(), Some(AcquireError::Busy));

    assert_eq!(pool.running("g2", "a"), Some(0), "g2 must be unaffected by g1 load");
    let _c = pool.try_acquire("g2").unwrap();
    assert_eq!(pool.running("g2", "a"), Some(1));
}

/// Unknown cluster/group sentinels: running() is None, admissions() is 0.
#[test]
fn unknown_cluster_and_group_are_sentinels() {
    let pool = pool(&[("a", 1)]);
    assert_eq!(pool.running("g", "nope"), None);
    assert_eq!(pool.running("nope", "a"), None);
    assert_eq!(pool.admissions("nope", "nope"), 0);
}

/// The permit reports the cluster it was actually routed to.
#[test]
fn permit_reports_routed_cluster() {
    let pool = pool(&[("a", 1), ("b", 1)]);
    let permit = pool.try_acquire("g").unwrap();
    let cluster = permit.cluster().to_string();
    assert!(cluster == "a" || cluster == "b");
    assert_eq!(pool.running("g", cluster.as_str()), Some(1));
}

/// reload() swaps the group set; the old group stops existing.
#[test]
fn reload_swaps_group_config() {
    let pool = pool(&[("a", 1)]);
    assert!(pool.try_acquire("g").is_ok());

    let config = PoolConfig::default().group("h", vec![ClusterConfig::new("x", 2)]);
    pool.reload(config);

    assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::UnknownGroup));
    assert!(pool.try_acquire("h").is_ok());
}

/// reconcile() overwrites the running counter with the engine's own count.
#[tokio::test]
async fn reconcile_sets_running_from_fetch() {
    let pool = pool(&[("a", 10)]);
    pool.reconcile("g", "a", || async { 3_u64 }).await;
    assert_eq!(pool.running("g", "a"), Some(3));
}
