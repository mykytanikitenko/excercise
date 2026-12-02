//! Cluster admission control for a SQL gateway.
//!
//! A gateway fronts several *groups* of engine clusters (Trino, StarRocks, ...).
//! Every incoming query must be admitted to one cluster of its target group
//! before it is forwarded, and each cluster accepts at most `max_running`
//! concurrent queries. The gateway handles thousands of queries per second,
//! so `try_acquire` sits on the hot path of every request.
//!
//! See README.md for the tasks.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterConfig {
    pub name: String,
    pub max_running: u64,
}

impl ClusterConfig {
    pub fn new(name: impl Into<String>, max_running: u64) -> Self {
        Self {
            name: name.into(),
            max_running,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PoolConfig {
    pub groups: HashMap<String, Vec<ClusterConfig>>,
}

impl PoolConfig {
    pub fn group(mut self, name: impl Into<String>, clusters: Vec<ClusterConfig>) -> Self {
        self.groups.insert(name.into(), clusters);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireError {
    /// The group does not exist in the current config.
    UnknownGroup,
    /// Every cluster in the group is at capacity.
    Busy,
    /// `acquire_timeout` waited for its full duration without getting a slot.
    Timeout,
}

// ---------------------------------------------------------------------------
// Private error types.
//
// Public signatures are frozen (README: "keep the public API"), so these errors
// cannot be part of the public surface. Every *fallible* private function gets
// its own error enum; near-identical enums are intentional and cheap.
// ---------------------------------------------------------------------------

/// Error from `ClusterState::try_increment`.
#[derive(Debug, Error)]
enum IncrementError {
    #[error("cluster is at capacity")]
    AtCapacity,
    #[error("running count overflow")]
    Overflow,
}

/// Error from `ClusterPool::clusters`.
#[derive(Debug, Error)]
enum ClustersError {
    #[error("unknown group `{0}`")]
    UnknownGroup(String),
}

/// Error from `ClusterPool::find`.
#[derive(Debug, Error)]
enum FindError {
    #[error(transparent)]
    Clusters(#[from] ClustersError),
    #[error("unknown cluster `{cluster}` in group `{group}`")]
    UnknownCluster { group: String, cluster: String },
}

/// Error from `ClusterPool::set_max_running_inner`.
#[derive(Debug, Error)]
enum SetMaxRunningError {
    #[error(transparent)]
    Find(#[from] FindError),
}

/// Error from `ClusterPool::reconcile_inner`.
#[derive(Debug, Error)]
enum ReconcileError {
    #[error(transparent)]
    Find(#[from] FindError),
}

/// Error from `ClusterState::available`.
#[derive(Debug, Error)]
enum AvailableError {
    #[error("running ({running}) exceeds max_running ({max})")]
    Underflow { running: u64, max: u64 },
}

/// Error from `ClusterState::decrement`.
#[derive(Debug, Error)]
enum DecrementError {
    #[error("running count underflow: releasing below zero")]
    Underflow,
}

/// Error from `ClusterPool::record_admission`.
#[derive(Debug, Error)]
enum AdmissionsError {
    #[error("admissions counter overflow")]
    Overflow,
}

#[derive(Debug)]
struct ClusterState {
    name: String,
    max_running: AtomicU64,
    running: AtomicU64,
}

impl ClusterState {
    fn new(config: &ClusterConfig) -> Self {
        Self {
            name: config.name.clone(),
            max_running: AtomicU64::new(config.max_running),
            running: AtomicU64::new(0),
        }
    }

    fn running(&self) -> u64 {
        self.running.load(Ordering::Relaxed)
    }

    fn max_running(&self) -> u64 {
        self.max_running.load(Ordering::Relaxed)
    }

    fn available(&self) -> Result<u64, AvailableError> {
        let max = self.max_running();
        let running = self.running();
        max.checked_sub(running)
            .ok_or(AvailableError::Underflow { running, max })
    }

    fn try_increment(&self) -> Result<(), IncrementError> {
        let current = self.running.load(Ordering::Relaxed);
        if current >= self.max_running() {
            return Err(IncrementError::AtCapacity);
        }
        let next = current.checked_add(1).ok_or(IncrementError::Overflow)?;
        self.running.store(next, Ordering::Relaxed);
        Ok(())
    }

    fn decrement(&self) -> Result<(), DecrementError> {
        let mut current = self.running.load(Ordering::Relaxed);
        loop {
            let Some(next) = current.checked_sub(1) else {
                return Err(DecrementError::Underflow);
            };
            match self
                .running
                .compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return Ok(()),
                Err(actual) => current = actual,
            }
        }
    }
}

#[derive(Debug, Clone)]
struct Candidate {
    name: String,
    available: u64,
}

/// Least-loaded selection: the candidate with the most free slots wins.
fn pick(candidates: &[Candidate]) -> Option<usize> {
    candidates
        .iter()
        .enumerate()
        .max_by_key(|(_, c)| c.available)
        .map(|(i, _)| i)
}

pub struct ClusterPool {
    groups: RwLock<HashMap<String, Vec<Arc<ClusterState>>>>,
    admissions: Mutex<HashMap<String, u64>>,
}

impl ClusterPool {
    pub fn new(config: PoolConfig) -> Arc<Self> {
        Arc::new(Self {
            groups: RwLock::new(build_groups(&config)),
            admissions: Mutex::new(HashMap::new()),
        })
    }

    // -- lock helpers.
    //
    // `RwLock::read`/`write` and `Mutex::lock` return `Result<Guard, PoisonError>`.
    // Poison only means a thread panicked while holding the lock; the guard is
    // still usable, so we recover it (`into_inner`) instead of panicking.

    fn read_groups(&self) -> RwLockReadGuard<'_, HashMap<String, Vec<Arc<ClusterState>>>> {
        self.groups.read().unwrap_or_else(|p| p.into_inner())
    }

    fn write_groups(&self) -> RwLockWriteGuard<'_, HashMap<String, Vec<Arc<ClusterState>>>> {
        self.groups.write().unwrap_or_else(|p| p.into_inner())
    }

    fn lock_admissions(&self) -> MutexGuard<'_, HashMap<String, u64>> {
        self.admissions.lock().unwrap_or_else(|p| p.into_inner())
    }

    // -- private fallible helpers (one error enum each).

    fn clusters(&self, group: &str) -> Result<Vec<Arc<ClusterState>>, ClustersError> {
        self.read_groups()
            .get(group)
            .cloned()
            .ok_or_else(|| ClustersError::UnknownGroup(group.to_string()))
    }

    fn find(&self, group: &str, cluster: &str) -> Result<Arc<ClusterState>, FindError> {
        self.clusters(group)?
            .into_iter()
            .find(|c| c.name == cluster)
            .ok_or_else(|| FindError::UnknownCluster {
                group: group.to_string(),
                cluster: cluster.to_string(),
            })
    }

    fn set_max_running_inner(
        &self,
        group: &str,
        cluster: &str,
        max_running: u64,
    ) -> Result<(), SetMaxRunningError> {
        let state = self.find(group, cluster)?;
        state.max_running.store(max_running, Ordering::Relaxed);
        Ok(())
    }

    async fn reconcile_inner<F, Fut>(
        &self,
        group: &str,
        cluster: &str,
        fetch: F,
    ) -> Result<(), ReconcileError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = u64>,
    {
        // Fetch first, matching the original order (the engine count is fetched
        // even when the cluster is unknown).
        let target = fetch().await;
        let state = self.find(group, cluster)?;
        state.running.store(target, Ordering::Relaxed);
        Ok(())
    }

    fn record_admission(&self, group: &str, cluster: &str) -> Result<(), AdmissionsError> {
        let mut admissions = self.lock_admissions();
        let count = admissions.entry(format!("{group}/{cluster}")).or_insert(0);
        *count = count.checked_add(1).ok_or(AdmissionsError::Overflow)?;
        Ok(())
    }

    fn release(&self, group: &str, cluster: &str) -> Result<(), DecrementError> {
        // Releasing a permit for a cluster that was since removed (reload) is a
        // legitimate no-op: the slot is already gone.
        if let Ok(state) = self.find(group, cluster) {
            state.decrement()?;
        }
        Ok(())
    }

    // -- public API (signatures frozen; thin wrappers over the helpers).

    /// Admit one query to the least-loaded cluster of `group`, or fail fast with `Busy`.
    pub fn try_acquire(self: &Arc<Self>, group: &str) -> Result<Permit, AcquireError> {
        let clusters = self.clusters(group).map_err(|_| AcquireError::UnknownGroup)?;

        let candidates: Vec<Candidate> = clusters
            .iter()
            .map(|c| {
                let available = c.available().unwrap_or_else(|e| panic!("{e}"));
                Candidate {
                    name: c.name.clone(),
                    available,
                }
            })
            .filter(|c| c.available > 0)
            .collect();

        let chosen = pick(&candidates).ok_or(AcquireError::Busy)?;
        let name = candidates[chosen].name.clone();
        let state = clusters
            .iter()
            .find(|c| c.name == name)
            .ok_or(AcquireError::Busy)?;

        state.try_increment().map_err(|e| match e {
            IncrementError::AtCapacity => AcquireError::Busy,
            IncrementError::Overflow => panic!("running count overflow on increment"),
        })?;

        self.record_admission(group, &name)
            .unwrap_or_else(|e| panic!("{e}"));

        Ok(Permit {
            pool: Arc::clone(self),
            group: group.to_string(),
            cluster: name,
        })
    }

    /// Part 3: like `try_acquire`, but wait up to `wait` for a slot to free up.
    pub async fn acquire_timeout(
        self: &Arc<Self>,
        group: &str,
        wait: Duration,
    ) -> Result<Permit, AcquireError> {
        let _ = (group, wait);
        todo!("Part 3")
    }

    /// Current running count for a cluster, or `None` if it is not in the current config.
    pub fn running(&self, group: &str, cluster: &str) -> Option<u64> {
        self.find(group, cluster).map(|c| c.running()).ok()
    }

    /// Number of callers currently waiting inside `acquire_timeout` for `group`.
    pub fn queued(&self, group: &str) -> u64 {
        let _ = group;
        todo!("Part 3")
    }

    /// Total queries ever admitted to a cluster (a metric scraped by Prometheus).
    pub fn admissions(&self, group: &str, cluster: &str) -> u64 {
        self.lock_admissions()
            .get(&format!("{group}/{cluster}"))
            .copied()
            .unwrap_or(0)
    }

    /// Admin API: change a cluster's capacity at runtime.
    pub fn set_max_running(&self, group: &str, cluster: &str, max_running: u64) {
        // Fail loudly on a typo'd/stale name: a silent no-op here is how an
        // operator believes they cut capacity when they did not (see INC-2).
        self.set_max_running_inner(group, cluster, max_running)
            .expect("set_max_running on unknown group/cluster");
    }

    /// Bonus: swap in a new config while queries are in flight.
    ///
    /// A cluster keeps its identity across reloads by (group, name). Clusters removed
    /// from the config take no new queries; clusters added to it take traffic at once.
    pub fn reload(&self, config: PoolConfig) {
        *self.write_groups() = build_groups(&config);
    }

    /// Bonus: correct a cluster's running counter against the engine's own count.
    /// `fetch` asks the engine how many queries it is running; it is slow.
    pub async fn reconcile<F, Fut>(&self, group: &str, cluster: &str, fetch: F)
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = u64>,
    {
        self.reconcile_inner(group, cluster, fetch)
            .await
            .expect("reconcile on unknown group/cluster");
    }
}

fn build_groups(config: &PoolConfig) -> HashMap<String, Vec<Arc<ClusterState>>> {
    config
        .groups
        .iter()
        .map(|(group, clusters)| {
            let states = clusters.iter().map(|c| Arc::new(ClusterState::new(c))).collect();
            (group.clone(), states)
        })
        .collect()
}

/// Proof of admission. The holder may run one query on `cluster()`.
pub struct Permit {
    pool: Arc<ClusterPool>,
    group: String,
    cluster: String,
}

impl Permit {
    pub fn cluster(&self) -> &str {
        &self.cluster
    }

    /// Give the slot back once the query has finished.
    pub fn release(self) {
        // Underflow means the counter lost increments and is releasing below
        // zero — an invariant violation the frozen `release` signature cannot
        // carry, so fail loudly.
        self.pool
            .release(&self.group, &self.cluster)
            .unwrap_or_else(|e| panic!("{e}"));
    }
}
