//! Gated micro-benchmarks of each hot-path operation, for validating the Part 2
//! bottleneck hypotheses directly. Build with `cargo bench --features bench`.
use std::sync::Arc;
use std::time::Duration;

use admission::bench;
use admission::{ClusterConfig, ClusterPool, PoolConfig};
use criterion::{criterion_group, criterion_main, Criterion};

fn pool() -> Arc<ClusterPool> {
    ClusterPool::new(PoolConfig::default().group(
        "analytics",
        (0..8)
            .map(|i| ClusterConfig::new(format!("trino-{i}"), 1_000_000))
            .collect(),
    ))
}

/// H1 — per-cluster atomic admissions increment (relaxed `fetch_update`).
fn bench_h1_record_admission(c: &mut Criterion) {
    let pool = pool();
    c.bench_function("h1_record_admission", |b| {
        b.iter(|| pool.bench_record_admission("analytics", "trino-0"));
    });
}

/// H2 — RwLock read + HashMap get + Vec<Arc> clone.
fn bench_h2_clusters(c: &mut Criterion) {
    let pool = pool();
    c.bench_function("h2_clusters_clone", |b| {
        b.iter(|| std::hint::black_box(pool.bench_clusters_len("analytics")));
    });
}

/// H3+H4 — candidate build (available + name clone) + sort.
fn bench_h3h4_candidates(c: &mut Criterion) {
    let pool = pool();
    c.bench_function("h3h4_build_sort_candidates", |b| {
        b.iter(|| std::hint::black_box(pool.bench_build_and_sort_candidates_len("analytics")));
    });
}

/// H5 — release path locate: find = clone + linear scan.
fn bench_h5_find(c: &mut Criterion) {
    let pool = pool();
    c.bench_function("h5_find", |b| {
        b.iter(|| std::hint::black_box(pool.bench_find_running("analytics", "trino-0")));
    });
}

/// H6 — `available()`: two relaxed loads + checked_sub.
fn bench_h6_available(c: &mut Criterion) {
    let s = bench::state("trino-0", 1_000_000);
    c.bench_function("h6_available", |b| {
        b.iter(|| std::hint::black_box(s.available()));
    });
}

/// H6 — increment + decrement CAS pair (the inherent counter cost).
fn bench_h6_counter(c: &mut Criterion) {
    let s = bench::state("trino-0", 1_000_000);
    c.bench_function("h6_increment_decrement", |b| {
        b.iter(|| {
            std::hint::black_box(s.try_increment());
            std::hint::black_box(s.decrement());
        });
    });
}

criterion_group! {
    name = internals;
    config = Criterion::default().measurement_time(Duration::from_secs(2));
    targets = bench_h1_record_admission, bench_h2_clusters, bench_h3h4_candidates,
              bench_h5_find, bench_h6_available, bench_h6_counter
}
criterion_main!(internals);
