//! The PK directory: Primary key -> DocKey of the Current revision, on the fjall keyspace "pk"
//! in the same database as the Operation directory (ADR-0004).
//!
//! Keys: `p | pk` -> DocKey (12 B, F10). A DeleteById removes the key: fjall's tombstone is the
//! deleted state. `m` -> the last Seq applied (LE), in the same fjall batch as the entries.
//! `j | job_id (BE) | DocKey` -> pk: a Delete job's resolved keys, from its `DeleteDocKeys`
//! chunks, waiting for its `DeleteJobDone`, which retires them unless it aborts (ds2.39).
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
use thoth_format::{DocKey, RecordBody};

const ENTRY: u8 = b'p';
const APPLIED: &[u8] = b"m";
const WAITING: u8 = b'j';

/// Last write per Primary key in one fjall batch: `None` deletes. One fjall batch has one
/// seqno, so two writes of a key in it would be ambiguous; the map keeps the last.
pub(crate) type PkWrites = HashMap<Vec<u8>, Option<DocKey>>;

/// A Delete job's record as the PK directory applies it (ds2.39), from the engine's own
/// Batches only: a client cannot retire keys through a job it did not submit.
pub(crate) enum JobWrite {
    /// A `DeleteDocKeys` chunk: its keys wait in the directory for the job's end.
    Keys {
        job_id: u64,
        keys: Vec<(DocKey, Vec<u8>)>,
    },
    /// A `DeleteJobDone`: unless it aborts the job, retires every waiting key; either way the
    /// waiting keys go.
    Done { job_id: u64, aborted: bool },
}

impl JobWrite {
    pub fn of(body: &RecordBody) -> Option<Self> {
        match body {
            RecordBody::DeleteDocKeys(c) => Some(Self::Keys {
                job_id: c.job_id,
                keys: c
                    .doc_keys
                    .iter()
                    .copied()
                    .zip(c.pks.iter().cloned())
                    .collect(),
            }),
            RecordBody::DeleteJobDone(d) => Some(Self::Done {
                job_id: d.job_id,
                aborted: d.resolved_count == crate::visibility::ABORTED,
            }),
            _ => None,
        }
    }
}

fn waiting_prefix(job_id: u64) -> Vec<u8> {
    [&[WAITING][..], &job_id.to_be_bytes()].concat()
}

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

    /// Stages `writes` and the Delete job records `jobs`, in log order, with `applied_seq`. A
    /// `DeleteJobDone` is applied against the final `writes`: every mutation of the batch
    /// comes after the job's cut, so it wins over the retirement.
    pub fn stage<'a>(
        &self,
        batch: &mut WriteBatch,
        writes: &mut PkWrites,
        jobs: impl IntoIterator<Item = &'a JobWrite>,
        applied_seq: u64,
    ) -> Result<(), LogError> {
        let mut waiting: HashMap<u64, Vec<(DocKey, Vec<u8>)>> = HashMap::new();
        for job in jobs {
            match job {
                // A key whose Put was already gone (empty pk) has nothing to retire.
                JobWrite::Keys { job_id, keys } => waiting
                    .entry(*job_id)
                    .or_default()
                    .extend(keys.iter().filter(|(_, pk)| !pk.is_empty()).cloned()),
                JobWrite::Done { job_id, aborted } => {
                    let mut keys = waiting.remove(job_id).unwrap_or_default();
                    let prefix = waiting_prefix(*job_id);
                    for kv in self.ks.prefix(&prefix) {
                        let (k, pk) = kv.into_inner()?;
                        let doc_key = DocKey::decode(&k[prefix.len()..]).map_err(|e| {
                            self.malformed(format!("waiting job key is not a DocKey: {e}"))
                        })?;
                        batch.remove(&self.ks, k.to_vec());
                        keys.push((doc_key, pk.to_vec()));
                    }
                    if !aborted {
                        for (doc_key, pk) in keys {
                            self.retire(writes, pk, doc_key)?;
                        }
                    }
                }
            }
        }
        for (job_id, keys) in waiting {
            for (doc_key, pk) in keys {
                let key = [waiting_prefix(job_id), doc_key.encode().to_vec()].concat();
                batch.insert(&self.ks, key, pk);
            }
        }
        for (pk, doc_key) in writes.iter() {
            match doc_key {
                Some(k) => batch.insert(&self.ks, entry_key(pk), k.encode().to_vec()),
                None => batch.remove(&self.ks, entry_key(pk)),
            }
        }
        batch.insert(&self.ks, APPLIED, applied_seq.to_le_bytes().to_vec());
        Ok(())
    }

    /// Removes `pk` if the directory, with `writes` over it, names a Revision of `doc_key`'s
    /// origin at or below it: the job deleted that one, so any older one is dead too (a
    /// rebuild may read an older Put back once compaction dropped the job's), and a later Put
    /// survives.
    fn retire(&self, writes: &mut PkWrites, pk: Vec<u8>, doc_key: DocKey) -> Result<(), LogError> {
        let current = match writes.get(&pk) {
            Some(w) => *w,
            None => self.get(&pk)?,
        };
        if current.is_some_and(|c| {
            c.origin_shard_id == doc_key.origin_shard_id && c.put_seq <= doc_key.put_seq
        }) {
            writes.insert(pk, None);
        }
        Ok(())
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
        // fjall waits only for a memtable it rotated itself: one `rotate` sealed in the
        // background (a quiet Shard's, 4dk) leaves the active one empty and is not waited for.
        while self.ks.tree.sealed_memtable_count() > 0 {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        self.poll_durable();
        Ok(())
    }

    /// Rotates the active memtable, if not empty, for fjall to flush in the background; the
    /// next [`Self::poll_durable`] after its table lands advances the watermark.
    pub fn rotate(&self) -> Result<(), LogError> {
        self.ks.rotate_memtable()?;
        Ok(())
    }

    /// Frozen memtables waiting for their flush to land.
    pub fn frozen(&self) -> usize {
        self.ks.tree.sealed_memtable_count()
    }

    /// Seq covered by durable runs.
    pub fn durable_seq(&self) -> u64 {
        self.durable.load(Ordering::Acquire)
    }
}
