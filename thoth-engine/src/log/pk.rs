//! The PK directory: Primary key -> DocKey of the Current revision, on the fjall keyspace "pk"
//! in the same database as the Operation directory (ADR-0004).
//!
//! Keys: `p | pk` -> DocKey (12 B, F10). A DeleteById removes the key: fjall's tombstone is the
//! deleted state. `m` -> the last Seq applied (LE), in the same fjall batch as the entries.
//!
//! The memtable is the committed tail: the writer applies a group's entries in memory before it
//! acknowledges, so an acknowledged Put is readable at once. `pk_directory_seq` is the Seq
//! covered by durable runs (flushed tables): every batch rewrites the meta key, and a ring maps
//! each batch's fjall seqno to its Seq until fjall's highest persisted seqno passes it.
use super::LogError;
use crate::config::EngineConfig;
use fjall::{
    AbstractTree, Database, Keyspace, KeyspaceCreateOptions, OwnedWriteBatch as WriteBatch,
};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use thoth_format::DocKey;

const ENTRY: u8 = b'p';
const APPLIED: &[u8] = b"m";

/// Last write per Primary key in one fjall batch: `None` deletes. One fjall batch has one
/// seqno, so two writes of a key in it would be ambiguous; the map keeps the last.
pub(crate) type PkWrites = HashMap<Vec<u8>, Option<DocKey>>;

pub(crate) struct PkDirectory {
    db: Database,
    /// The fjall database's directory, for errors.
    path: PathBuf,
    ks: Keyspace,
    memtable_bytes: u64,
    queue_depth: usize,
    stall_poll: Duration,
    /// (fjall seqno, Seq) of applied batches not yet known to be in a flushed table.
    pending: Mutex<VecDeque<(u64, u64)>>,
    durable: AtomicU64,
    stalled: Mutex<f64>,
    /// Most frozen memtables seen right after a batch; `memtable_queue_depth` + 1 at most.
    frozen_peak: AtomicUsize,
}

fn entry_key(pk: &[u8]) -> Vec<u8> {
    [&[ENTRY][..], pk].concat()
}

impl PkDirectory {
    /// `durable_hint` is the manifest's checkpoint. It holds only for the directory that
    /// reported it: one that has applied less (rebuilt or replaced) starts from 0.
    pub fn open(
        db: &Database,
        path: PathBuf,
        config: &EngineConfig,
        durable_hint: u64,
    ) -> Result<Self, LogError> {
        let memtable_bytes = config.memory.memtable_bytes;
        let ks = db.keyspace("pk", || {
            KeyspaceCreateOptions::default().max_memtable_size(memtable_bytes)
        })?;
        let dir = Self {
            db: db.clone(),
            path,
            ks,
            memtable_bytes,
            queue_depth: config.pk_directory.memtable_queue_depth as usize,
            stall_poll: config.pk_directory.stall_poll_interval,
            pending: Mutex::default(),
            durable: AtomicU64::new(0),
            stalled: Mutex::new(0.0),
            frozen_peak: AtomicUsize::new(0),
        };
        if dir.applied_seq()? >= durable_hint {
            dir.durable.store(durable_hint, Ordering::Relaxed);
        }
        Ok(dir)
    }

    fn malformed(&self, what: String) -> LogError {
        LogError::Inconsistent {
            path: self.path.clone(),
            reason: format!("PK directory: {what}"),
        }
    }

    pub fn applied_seq(&self) -> Result<u64, LogError> {
        match self.ks.get(APPLIED)? {
            None => Ok(0),
            Some(v) => <[u8; 8]>::try_from(&v[..])
                .map(u64::from_le_bytes)
                .map_err(|_| self.malformed(format!("applied Seq of {} bytes", v.len()))),
        }
    }

    /// Call once on open after catch-up: everything fjall holds now is applied up to `applied`,
    /// and is durable once a flush passes the current seqno.
    pub fn start(&self, applied: u64) {
        if self.ks.tree.get_highest_memtable_seqno().is_none() {
            self.durable.fetch_max(applied, Ordering::Release);
        } else {
            self.note_committed(applied);
        }
    }

    /// A value that is not a DocKey is damage outside the engine: `Inconsistent`, never a panic.
    pub fn get(&self, pk: &[u8]) -> Result<Option<DocKey>, LogError> {
        let Some(v) = self.ks.get(entry_key(pk))? else {
            return Ok(None);
        };
        DocKey::decode(&v)
            .map(Some)
            .map_err(|e| self.malformed(format!("entry of {} bytes is not a DocKey: {e}", v.len())))
    }

    pub fn stage(&self, batch: &mut WriteBatch, writes: &PkWrites, applied_seq: u64) {
        for (pk, doc_key) in writes {
            match doc_key {
                Some(k) => batch.insert(&self.ks, entry_key(pk), k.encode().to_vec()),
                None => batch.remove(&self.ks, entry_key(pk)),
            }
        }
        batch.insert(&self.ks, APPLIED, applied_seq.to_le_bytes().to_vec());
    }

    /// Records the batch just committed (all directory writes come from one thread, so the
    /// database's last seqno is that batch's) and advances the durable watermark.
    pub fn note_committed(&self, applied_seq: u64) {
        self.note_batch();
        let seqno = self.db.seqno().saturating_sub(1);
        self.lock_pending().push_back((seqno, applied_seq));
        self.poll_durable();
    }

    fn lock_pending(&self) -> std::sync::MutexGuard<'_, VecDeque<(u64, u64)>> {
        self.pending.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Advances `pk_directory_seq` to the newest batch inside a flushed table.
    pub fn poll_durable(&self) {
        let Some(persisted) = self.ks.tree.get_highest_persisted_seqno() else {
            return;
        };
        let mut pending = self.lock_pending();
        let mut covered = None;
        while let Some(&(seqno, seq)) = pending.front() {
            if seqno > persisted {
                break;
            }
            covered = Some(seq);
            pending.pop_front();
        }
        if let Some(seq) = covered {
            // Release: pairs with the Acquire in `durable_seq`; it orders nothing else, but a
            // reader that sees the value sees the batch behind it applied.
            self.durable.fetch_max(seq, Ordering::Release);
        }
    }

    /// Flushes the active memtable, waits for its table, and advances the durable watermark.
    pub fn flush(&self) -> Result<(), LogError> {
        self.ks.rotate_memtable_and_wait()?;
        self.poll_durable();
        Ok(())
    }

    /// Seq covered by durable runs.
    pub fn durable_seq(&self) -> u64 {
        self.durable.load(Ordering::Acquire)
    }

    /// Records the frozen memtables after a fjall batch (relaxed: a statistic, orders nothing).
    pub fn note_batch(&self) {
        self.frozen_peak
            .fetch_max(self.ks.sealed_memtable_count(), Ordering::Relaxed);
    }

    pub fn frozen_peak(&self) -> usize {
        self.frozen_peak.load(Ordering::Relaxed)
    }

    /// Total seconds spent in [`PkDirectory::wait_for_room`].
    pub fn stall_seconds(&self) -> f64 {
        *self.stalled.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The last-resort valve, before every fjall batch (commits and catch-up): waits while more
    /// frozen memtables queue for flush than `pk_directory.memtable_queue_depth`, counting the
    /// wait in [`PkDirectory::stall_seconds`].
    pub fn wait_for_room(&self) {
        let started = Instant::now();
        let mut waited = false;
        while self.ks.sealed_memtable_count() > self.queue_depth {
            waited = true;
            std::thread::sleep(self.stall_poll);
        }
        if waited {
            let mut total = self.stalled.lock().unwrap_or_else(|p| p.into_inner());
            *total += started.elapsed().as_secs_f64();
            tracing::warn!(
                seconds = started.elapsed().as_secs_f64(),
                "PK directory write stall: flushes are behind"
            );
        }
    }

    /// Memtable bytes: the active memtable's, plus each frozen one at its budget (an upper
    /// bound: fjall does not expose their sizes).
    pub fn memtable_bytes(&self) -> u64 {
        self.ks.tree.active_memtable().size()
            + self.ks.sealed_memtable_count() as u64 * self.memtable_bytes
    }
}
