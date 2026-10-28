//! An Engine hosts many Shards. They share its ingest budgets (L10) and one fjall Database
//! holding each Shard's Operation and PK directories as keyspaces of their own (ADR-0004,
//! INVARIANTS P7). Memtable budgets and the frozen-memtable valve are engine-wide too (P4).
use super::metrics::{names, Budget};
use super::{LogError, Shard, ShardIdentity};
use crate::clock::Clock;
use crate::config::{EngineConfig, Pool};
use crate::fs::Fs;
use crate::telemetry::POOL_BYTES;
use fjall::{AbstractTree, Database, Keyspace, KeyspaceCreateOptions};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// Owns what every Shard opened through it shares. Shards keep it alive, so it may be dropped
/// while they are open.
pub struct Engine {
    inner: Arc<EngineInner>,
}

/// One open Shard's directory keyspaces.
#[derive(Clone)]
pub(crate) struct Keyspaces {
    pub ops: Keyspace,
    pub pk: Keyspace,
}

pub(crate) struct EngineInner {
    /// The fjall Database's directory, for errors.
    pub path: PathBuf,
    pub config: EngineConfig,
    pub db: Database,
    pub backlog: Budget,
    pub ingest: Budget,
    open: Mutex<HashMap<ShardIdentity, Keyspaces>>,
    stalled: Mutex<f64>,
    /// Most frozen PK memtables seen engine-wide right after a batch.
    frozen_peak: AtomicUsize,
}

impl Engine {
    /// Opens or creates the shared fjall Database at `directories`. `config` must already be
    /// validated; every Shard opened through this Engine uses it.
    ///
    /// The budgets' gauges are created here, so wrap this call in a
    /// [`crate::telemetry::Telemetry`] scope too.
    pub fn open(directories: &Path, config: EngineConfig) -> Result<Self, LogError> {
        // The op cache budget is split between fjall's block cache, one per Database, and the
        // Operation directories' memtables, engine-wide (see `note_batch`).
        let db = Database::builder(directories)
            .cache_size(config.memory.op_cache_bytes / 2)
            // The Canonical log is the authority: catch-up replays what the directories lost.
            .manual_journal_persist(true)
            .worker_threads(config.log.op_directory_worker_threads as usize)
            .open()?;
        Ok(Self {
            inner: Arc::new(EngineInner {
                path: directories.to_owned(),
                backlog: Budget::new(
                    config.log.group_commit_max_backlog_batches.into(),
                    ::metrics::gauge!(names::BACKLOG_BATCHES),
                ),
                ingest: Budget::new(
                    config.memory.ingest_bytes,
                    ::metrics::gauge!(POOL_BYTES, "pool" => Pool::Ingest.name()),
                ),
                config,
                db,
                open: Mutex::default(),
                stalled: Mutex::new(0.0),
                frozen_peak: AtomicUsize::new(0),
            }),
        })
    }

    /// Opens or creates the Shard at `root` (see [`Shard::open`]). One identity can be open
    /// once per Engine: a second open fails with [`LogError::AlreadyOpen`].
    pub fn open_shard(
        &self,
        fs: Arc<dyn Fs>,
        root: &Path,
        identity: ShardIdentity,
        clock: Arc<dyn Clock>,
    ) -> Result<Shard, LogError> {
        Shard::open_in(Arc::clone(&self.inner), fs, root, identity, clock)
    }
}

/// Registers an open Shard's keyspaces with its Engine; dropping it unregisters them.
pub(crate) struct Slot {
    engine: Arc<EngineInner>,
    identity: ShardIdentity,
    pub keyspaces: Keyspaces,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.engine.lock_open().remove(&self.identity);
    }
}

impl EngineInner {
    fn lock_open(&self) -> std::sync::MutexGuard<'_, HashMap<ShardIdentity, Keyspaces>> {
        self.open.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Creates or opens `identity`'s keyspaces and claims them for one Shard.
    pub fn register(self: &Arc<Self>, identity: ShardIdentity) -> Result<Slot, LogError> {
        let ops_memtable = self.config.memory.op_cache_bytes / 2;
        let pk_memtable = self.config.memory.memtable_bytes;
        let keyspaces = Keyspaces {
            ops: self.db.keyspace(&identity.keyspace_name("ops"), || {
                KeyspaceCreateOptions::default().max_memtable_size(ops_memtable)
            })?,
            pk: self.db.keyspace(&identity.keyspace_name("pk"), || {
                KeyspaceCreateOptions::default().max_memtable_size(pk_memtable)
            })?,
        };
        let mut open = self.lock_open();
        if open.contains_key(&identity) {
            return Err(LogError::AlreadyOpen(identity));
        }
        open.insert(identity, keyspaces.clone());
        Ok(Slot {
            engine: Arc::clone(self),
            identity,
            keyspaces,
        })
    }

    fn frozen_pk_memtables(&self) -> usize {
        self.lock_open()
            .values()
            .map(|k| k.pk.sealed_memtable_count())
            .sum()
    }

    /// The last-resort valve, before every fjall batch (commits and catch-up): waits while more
    /// frozen PK memtables, summed over every Shard, queue for flush than
    /// `pk_directory.memtable_queue_depth`, counting the wait in [`Self::stall_seconds`].
    pub fn wait_for_room(&self) {
        let depth = self.config.pk_directory.memtable_queue_depth as usize;
        let started = Instant::now();
        let mut waited = false;
        while self.frozen_pk_memtables() > depth {
            waited = true;
            std::thread::sleep(self.config.pk_directory.stall_poll_interval);
        }
        if waited {
            *self.stalled.lock().unwrap_or_else(|p| p.into_inner()) +=
                started.elapsed().as_secs_f64();
            tracing::warn!(
                seconds = started.elapsed().as_secs_f64(),
                "PK directory write stall: flushes are behind"
            );
        }
    }

    /// After every fjall batch: keeps the active memtables, summed over every Shard, within
    /// `memory.memtable_bytes` (PK) and half of `memory.op_cache_bytes` (Operation) by rotating
    /// the largest, and records the frozen PK memtables. fjall rotates one keyspace at its own
    /// budget, but its Database-wide write buffer cap is not enforced in 3.1.13.
    pub fn note_batch(&self) {
        let open = self.lock_open();
        let pk: Vec<_> = open.values().map(|k| &k.pk).collect();
        let ops: Vec<_> = open.values().map(|k| &k.ops).collect();
        rotate_over_budget(&pk, self.config.memory.memtable_bytes);
        rotate_over_budget(&ops, self.config.memory.op_cache_bytes / 2);
        let frozen = pk.iter().map(|k| k.sealed_memtable_count()).sum();
        // Relaxed: a statistic, orders nothing.
        self.frozen_peak.fetch_max(frozen, Ordering::Relaxed);
    }

    pub fn frozen_peak(&self) -> usize {
        self.frozen_peak.load(Ordering::Relaxed)
    }

    /// Total seconds any Shard's writer spent in [`Self::wait_for_room`].
    pub fn stall_seconds(&self) -> f64 {
        *self.stalled.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// PK memtable bytes over every Shard: the active memtables, plus each frozen one at its
    /// budget (an upper bound: fjall does not expose their sizes).
    pub fn memtable_bytes(&self) -> u64 {
        self.lock_open()
            .values()
            .map(|k| {
                k.pk.tree.active_memtable().size()
                    + k.pk.sealed_memtable_count() as u64 * self.config.memory.memtable_bytes
            })
            .sum()
    }
}

/// Rotates the largest active memtable until their sum fits `budget`.
fn rotate_over_budget(keyspaces: &[&Keyspace], budget: u64) {
    let size = |k: &Keyspace| k.tree.active_memtable().size();
    while keyspaces.iter().map(|k| size(k)).sum::<u64>() > budget {
        let largest = keyspaces.iter().max_by_key(|k| size(k)).expect("non-empty");
        match largest.rotate_memtable() {
            Ok(true) => {}
            // Nothing to rotate (raced a flush) or fjall failed: the next batch retries, and
            // fjall's own per-keyspace limit still holds.
            Ok(false) => break,
            Err(error) => {
                tracing::warn!(%error, "memtable rotation failed");
                break;
            }
        }
    }
}
