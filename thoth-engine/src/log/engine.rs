//! An Engine hosts many Shards. They share its ingest budgets (L10) and one fjall Database
//! holding each Shard's Operation and PK directories as keyspaces of their own (ADR-0004,
//! INVARIANTS P7). Memtable budgets and the frozen-memtable valve are engine-wide too (P4), and
//! so are the compaction pool (CC6) and the index-build pool the derived workers reserve from (R5).
use super::compaction::CompactionPool;
use super::metrics::{names, Budget};
use super::{LogError, Shard, ShardIdentity};
use crate::clock::Clock;
use crate::config::{EngineConfig, Pool};
use crate::fs::Fs;
use crate::telemetry::POOL_BYTES;
use fjall::{AbstractTree, Database, Keyspace, KeyspaceCreateOptions, PersistMode};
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
    /// Seals' and compactions' buffers, all Shards' (INVARIANTS C2, CC6).
    pub compaction: Arc<CompactionPool>,
    /// The index-build pool every Shard's derived worker and backfill reserves from.
    pub index_build: Budget,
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
                compaction: Arc::new(CompactionPool::new(
                    config.memory.compaction_bytes,
                    ::metrics::gauge!(POOL_BYTES, "pool" => Pool::Compaction.name()),
                )),
                index_build: Budget::new(
                    Pool::IndexBuild.budget_bytes(&config),
                    ::metrics::gauge!(POOL_BYTES, "pool" => Pool::IndexBuild.name()),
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

    /// Bytes of every memtable in the Database, active and frozen, open Shards' or not.
    #[doc(hidden)]
    pub fn write_buffer_bytes(&self) -> u64 {
        self.inner.db.write_buffer_size()
    }
}

/// Registers an open Shard's keyspaces with its Engine; dropping it unregisters them.
pub(crate) struct Slot {
    engine: Arc<EngineInner>,
    identity: ShardIdentity,
    pub keyspaces: Keyspaces,
}

impl Drop for Slot {
    /// The budgets count only open Shards, so a closing Shard's memtables are rotated to flush:
    /// otherwise they would stay resident, uncounted. Errors leave them to fjall's own limits.
    fn drop(&mut self) {
        self.engine.lock_open().remove(&self.identity);
        let _ = self.keyspaces.pk.rotate_memtable();
        let _ = self.keyspaces.ops.rotate_memtable();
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

    /// The open Shards' keyspaces, cloned so that no fjall call runs under the lock.
    fn open_keyspaces(&self) -> Vec<Keyspaces> {
        self.lock_open().values().cloned().collect()
    }

    fn frozen_pk_memtables(&self) -> usize {
        self.open_keyspaces()
            .iter()
            .map(|k| k.pk.sealed_memtable_count())
            .sum()
    }

    /// The last-resort valve, before every fjall batch (commits, catch-up and sweeps): waits
    /// while more frozen PK memtables, summed over every Shard, queue for flush than
    /// `pk_directory.memtable_queue_depth`, counting the wait in [`Self::stall_seconds`].
    ///
    /// Fail-stop: a poisoned Database never flushes again (fjall poisons it when a flush or
    /// compaction worker fails), so each poll probes it and returns its error instead.
    pub fn wait_for_room(&self) -> Result<(), LogError> {
        let depth = self.config.pk_directory.memtable_queue_depth as usize;
        let started = Instant::now();
        let mut waited = false;
        let mut result = Ok(());
        while self.frozen_pk_memtables() > depth {
            waited = true;
            // `persist` checks the poison flag first; Buffer only hands the journal to the OS.
            if let Err(error) = self.db.persist(PersistMode::Buffer) {
                result = Err(error.into());
                break;
            }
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
        result
    }

    /// After every fjall batch: keeps the active memtables, summed over every Shard, within
    /// `memory.memtable_bytes` (PK) and half of `memory.op_cache_bytes` (Operation) by rotating
    /// the largest, and records the frozen PK memtables. fjall rotates one keyspace at its own
    /// budget, but its Database-wide write buffer cap is not enforced in 3.1.13.
    pub fn note_batch(&self) {
        let open = self.open_keyspaces();
        let pk: Vec<_> = open.iter().map(|k| &k.pk).collect();
        let ops: Vec<_> = open.iter().map(|k| &k.ops).collect();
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

    /// PK memtable bytes at their actual size, over every Shard: the Database's memtable bytes
    /// less the active Operation memtables. fjall does not expose frozen memtables' sizes, only
    /// this total, so frozen Operation memtables count too (an upper bound).
    pub fn memtable_bytes(&self) -> u64 {
        let ops: u64 = self
            .open_keyspaces()
            .iter()
            .map(|k| k.ops.tree.active_memtable().size())
            .sum();
        self.db.write_buffer_size().saturating_sub(ops)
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::time::Duration;

    fn chmod_dirs(dir: &Path, mode: u32) {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                chmod_dirs(&entry.path(), mode);
            }
        }
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn the_valve_fails_instead_of_waiting_on_a_poisoned_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("directories");
        let mut config = EngineConfig::default();
        config.pk_directory.memtable_queue_depth = 1;
        config.validate().unwrap();
        let engine = Engine::open(&path, config).unwrap();
        let identity = |shard_id| ShardIdentity {
            tenant_id: 1,
            collection_id: 2,
            shard_id,
        };
        let slots: Vec<_> = (1..=2)
            .map(|id| engine.inner.register(identity(id)).unwrap())
            .collect();
        for slot in &slots {
            slot.keyspaces.pk.insert("k", "v").unwrap();
        }
        chmod_dirs(&path, 0o555);
        if std::fs::write(path.join("probe"), b"").is_ok() {
            chmod_dirs(&path, 0o755);
            eprintln!("skipped: this process writes to read-only directories");
            return;
        }
        // Two frozen memtables, over the queue depth of 1, that can never flush: the first
        // flush fails to create its table, and the worker's failure poisons the Database.
        for slot in &slots {
            assert!(slot.keyspaces.pk.rotate_memtable().unwrap());
        }
        let inner = Arc::clone(&engine.inner);
        let valve = std::thread::spawn(move || inner.wait_for_room());
        let deadline = Instant::now() + Duration::from_secs(5);
        while !valve.is_finished() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        let finished = valve.is_finished();
        chmod_dirs(&path, 0o755);
        assert!(finished, "the valve waits forever on a poisoned Database");
        match valve.join().unwrap() {
            Err(LogError::OpDirectory(fjall::Error::Poisoned)) => {}
            other => panic!("expected a poisoned Database error, got {other:?}"),
        }
    }
}
