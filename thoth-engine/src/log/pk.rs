//! The PK directory: Primary key -> DocKey of the Current revision, on the fjall keyspace "pk"
//! in the same database as the Operation directory (ADR-0004).
//!
//! Keys: `p | pk` -> DocKey (12 B, F10). A DeleteById removes the key: fjall's tombstone is the
//! deleted state. `m` -> the last Seq applied (LE), in the same fjall batch as the entries.
//!
//! The memtable is the committed tail: the writer applies a group's entries in memory before it
//! acknowledges, so an acknowledged Put is readable at once. `pk_directory_seq` is the Seq
//! covered by durable runs (flushed tables): every batch rewrites the meta key, and a ring maps
//! each batch's fjall seqno to its Seq until this keyspace's highest persisted seqno passes it.
//! The memtable budget and the write stall are the Engine's (`engine.rs`).
use super::LogError;
use fjall::{AbstractTree, Keyspace, OwnedWriteBatch as WriteBatch, Readable, Snapshot};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use thoth_format::DocKey;

const ENTRY: u8 = b'p';
const APPLIED: &[u8] = b"m";

/// Last write per Primary key in one fjall batch: `None` deletes. One fjall batch has one
/// seqno, so two writes of a key in it would be ambiguous; the map keeps the last.
pub(crate) type PkWrites = HashMap<Vec<u8>, Option<DocKey>>;

pub(crate) struct PkDirectory {
    /// The fjall database's directory, for errors.
    path: PathBuf,
    ks: Keyspace,
    /// (fjall seqno, Seq) of applied batches not yet known to be in a flushed table.
    pending: Mutex<VecDeque<(u64, u64)>>,
    durable: AtomicU64,
}

fn entry_key(pk: &[u8]) -> Vec<u8> {
    [&[ENTRY][..], pk].concat()
}

impl PkDirectory {
    /// `durable_hint` is the manifest's checkpoint. It holds only for the directory that
    /// reported it: one that has applied less (rebuilt or replaced) starts from 0.
    pub fn open(ks: Keyspace, path: PathBuf, durable_hint: u64) -> Result<Self, LogError> {
        let dir = Self {
            path,
            ks,
            pending: Mutex::default(),
            durable: AtomicU64::new(0),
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
        self.decode(self.ks.get(entry_key(pk))?)
    }

    fn decode(&self, v: Option<fjall::UserValue>) -> Result<Option<DocKey>, LogError> {
        let Some(v) = v else {
            return Ok(None);
        };
        DocKey::decode(&v)
            .map(Some)
            .map_err(|e| self.malformed(format!("entry of {} bytes is not a DocKey: {e}", v.len())))
    }

    /// [`Self::get`] as of `snapshot`, a snapshot of this directory's Database.
    pub fn get_at(&self, snapshot: &Snapshot, pk: &[u8]) -> Result<Option<DocKey>, LogError> {
        self.decode(snapshot.get(&self.ks, entry_key(pk))?)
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

    /// Records the batch just committed and advances the durable watermark. Only this Shard's
    /// writer writes this keyspace and every batch rewrites its meta key, so the keyspace's
    /// highest seqno is that batch's, whatever other Shards commit to the shared Database.
    pub fn note_committed(&self, applied_seq: u64) {
        let seqno = self.ks.tree.get_highest_seqno().unwrap_or(0);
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
}
