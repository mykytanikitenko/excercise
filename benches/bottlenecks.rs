//! Config-based bottleneck probes (no `bench` feature required): vary pool SHAPE
//! through the public API to isolate the hypotheses that are shape-dependent.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use admission::{ClusterConfig, ClusterPool, PoolConfig};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use tokio::sync::Semaphore;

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

/// H15 — Semaphore vs raw `AtomicU64` CAS: does a tokio `Semaphore` lower the
/// shared-counter CAS contention that `try_increment`/`decrement` hit? 8 threads.
///
/// Arm A is a faithful mimic of `ClusterState::try_increment`/`decrement` — a
/// relaxed `compare_exchange_weak` increment loop followed by a relaxed
/// decrement loop on a shared counter (max/underflow guards omitted: net-zero
/// per iteration means they never trip).
///
/// Arm B swaps the counter for a `Semaphore` with far more permits than the 8
/// workers can ever hold, so `try_acquire()` never blocks and the contention
/// surface is the same shared atomic.
fn bench_h15_semaphore_contention(c: &mut Criterion) {
    let mut group = c.benchmark_group("h15_semaphore_contention");
    group.throughput(Throughput::Elements(8));

    // Arm A — baseline: raw `AtomicU64` CAS increment + decrement loop.
    group.bench_function("cas_counter", |b| {
        let counter = Arc::new(AtomicU64::new(0));
        b.iter_custom(|iters| run_cas(&counter, 8, iters));
    });

    // Arm B — `Semaphore::try_acquire()` + drop the returned permit.
    group.bench_function("semaphore", |b| {
        let sem = Arc::new(Semaphore::new(1_000_000));
        b.iter_custom(|iters| run_semaphore(&sem, 8, iters));
    });

    group.finish();
}

fn run_cas(counter: &Arc<AtomicU64>, threads: usize, iters: u64) -> Duration {
    let barrier = Barrier::new(threads + 1);
    thread::scope(|s| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| {
                    barrier.wait();
                    for _ in 0..iters {
                        // try_increment
                        let mut cur = counter.load(Ordering::Relaxed);
                        loop {
                            match counter.compare_exchange_weak(
                                cur,
                                cur + 1,
                                Ordering::Relaxed,
                                Ordering::Relaxed,
                            ) {
                                Ok(_) => break,
                                Err(actual) => cur = actual,
                            }
                        }
                        // decrement
                        let mut cur = counter.load(Ordering::Relaxed);
                        loop {
                            match counter.compare_exchange_weak(
                                cur,
                                cur - 1,
                                Ordering::Relaxed,
                                Ordering::Relaxed,
                            ) {
                                Ok(_) => break,
                                Err(actual) => cur = actual,
                            }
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

fn run_semaphore(sem: &Arc<Semaphore>, threads: usize, iters: u64) -> Duration {
    let barrier = Barrier::new(threads + 1);
    thread::scope(|s| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| {
                    barrier.wait();
                    for _ in 0..iters {
                        let permit = sem.try_acquire().unwrap();
                        drop(permit);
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

criterion_group! {
    name = bottlenecks;
    config = Criterion::default().measurement_time(Duration::from_secs(3));
    targets = bench_h6_counter_contention, bench_h3h4_selection_cost, bench_h2_group_lookup_cost,
              bench_h15_semaphore_contention
}
criterion_main!(bottlenecks);
