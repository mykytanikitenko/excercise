//! Config-based bottleneck probes (no `bench` feature required): vary pool SHAPE
//! through the public API to isolate the hypotheses that are shape-dependent.
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use admission::{ClusterConfig, ClusterPool, PoolConfig};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};

fn pool(clusters: usize, groups: usize) -> Arc<ClusterPool> {
    let clusters = (0..clusters)
        .map(|i| ClusterConfig::new(format!("trino-{i}"), 1_000_000))
        .collect();
    let mut config = PoolConfig::default().group("analytics", clusters);
    for i in 0..groups.saturating_sub(1) {
        config = config.group(
            format!("tenant-{i}"),
            vec![ClusterConfig::new(format!("t{i}"), 1_000_000)],
        );
    }
    ClusterPool::new(config)
}

fn run(pool: &Arc<ClusterPool>, threads: usize, iters: u64) -> Duration {
    let barrier = Barrier::new(threads + 1);
    thread::scope(|s| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| {
                    barrier.wait();
                    for _ in 0..iters {
                        if let Ok(permit) = pool.try_acquire("analytics") {
                            permit.release();
                        }
                    }
                })
            })
            .collect();
        barrier.wait();
        let start = Instant::now();
        for w in workers {
            w.join().unwrap();
        }
        start.elapsed()
    })
}

/// H6 — `running` counter contention: 1 hot cluster vs 8 spread clusters @ 16 threads.
fn bench_h6_counter_contention(c: &mut Criterion) {
    let mut group = c.benchmark_group("h6_counter_contention");
    for clusters in [1usize, 8] {
        group.throughput(Throughput::Elements(16));
        group.bench_with_input(BenchmarkId::from_parameter(clusters), &clusters, |b, &clusters| {
            let pool = pool(clusters, 1);
            b.iter_custom(|iters| run(&pool, 16, iters));
        });
    }
    group.finish();
}

/// H3+H4 — per-cluster selection cost (available loads + name clone + sort) @ 1 thread.
fn bench_h3h4_selection_cost(c: &mut Criterion) {
    let mut group = c.benchmark_group("h3h4_selection_cost");
    for clusters in [8usize, 64, 128] {
        group.throughput(Throughput::Elements(1));
        group.bench_with_input(BenchmarkId::from_parameter(clusters), &clusters, |b, &clusters| {
            let pool = pool(clusters, 1);
            b.iter_custom(|iters| run(&pool, 1, iters));
        });
    }
    group.finish();
}

/// H2 — group-map size + RwLock read contention: 1 group vs 21 groups @ 16 threads.
fn bench_h2_group_lookup_cost(c: &mut Criterion) {
    let mut group = c.benchmark_group("h2_group_lookup_cost");
    for groups in [1usize, 21] {
        group.throughput(Throughput::Elements(16));
        group.bench_with_input(BenchmarkId::from_parameter(groups), &groups, |b, &groups| {
            let pool = pool(8, groups);
            b.iter_custom(|iters| run(&pool, 16, iters));
        });
    }
    group.finish();
}

criterion_group! {
    name = bottlenecks;
    config = Criterion::default().measurement_time(Duration::from_secs(3));
    targets = bench_h6_counter_contention, bench_h3h4_selection_cost, bench_h2_group_lookup_cost
}
criterion_main!(bottlenecks);
