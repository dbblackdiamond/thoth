//! The Operation directory: Op id -> (payload hash, outcome, commit time), on a fjall keyspace
//! (ADR-0004). Derived state: rebuilt from the Canonical log past its applied Seq on open.
//!
//! Keys: `o | op_id` -> `payload_hash 32 | first_seq u64 | last_seq u64 | committed_at_ms u64`
//! (LE); `e | committed_at_ms u64 BE | op_id` -> empty, the expiry index the sweep walks; `m` ->
//! the last Seq applied (LE), written in the same fjall batch as the entries it covers.
use super::engine::EngineInner;
use super::pk::{JobWrite, PkWrites};
use super::{Ack, AppendError, LogError, Shared};
use fjall::{Database, Keyspace, OwnedWriteBatch as WriteBatch, PersistMode};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use thoth_format::{DocKey, RecordBody};
use tokio::sync::oneshot;

const OP: u8 = b'o';
const EXPIRY: u8 = b'e';
const APPLIED: &[u8] = b"m";

type Waiter = oneshot::Sender<Result<Ack, AppendError>>;
pub(crate) type Outcome = oneshot::Receiver<Result<Ack, AppendError>>;

struct Inflight {
    payload_hash: [u8; 32],
    waiters: Vec<Waiter>,
}

pub(crate) enum Admission {
    /// Committed earlier with the same content, inside the retention window.
    Recorded(Ack),
    /// The same Batch is in flight; this resolves with its outcome.
    Wait(Outcome),
    /// New: the caller must submit it to the writer; this resolves with its outcome.
    Submit(Outcome),
}

pub(crate) struct Record {
    pub payload_hash: [u8; 32],
    pub ack: Ack,
    pub committed_at: u64,
}

pub(crate) struct OpDirectory {
    path: PathBuf,
    db: Database,
    ops: Keyspace,
    retention_ms: u64,
    /// Admission checks this map and then the keyspace under one lock, and the writer records an
    /// outcome in the keyspace before removing it here, so a duplicate always finds one of them.
    inflight: Mutex<HashMap<Vec<u8>, Inflight>>,
}

fn op_key(op_id: &[u8]) -> Vec<u8> {
    [&[OP][..], op_id].concat()
}

fn expiry_key(committed_at: u64, op_id: &[u8]) -> Vec<u8> {
    [&[EXPIRY][..], &committed_at.to_be_bytes(), op_id].concat()
}

/// Whether an entry committed at `committed_at` is past `retention_ms` at `now_ms`.
pub(crate) fn expired(committed_at: u64, now_ms: u64, retention_ms: u64) -> bool {
    now_ms >= committed_at.saturating_add(retention_ms)
}

/// The time through which Op ids are expired at `now_ms` under `retention_ms`: one committed at
/// or before it is; `None` when none is.
pub(crate) fn expired_through(now_ms: u64, retention_ms: u64) -> Option<u64> {
    now_ms.checked_sub(retention_ms)
}

/// Whether an Op id committed at `committed_at` is expired when Op ids are expired `through`.
pub(crate) fn expired_by(committed_at: u64, through: Option<u64>) -> bool {
    through.is_some_and(|t| committed_at <= t)
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn failed(e: fjall::Error) -> AppendError {
    AppendError::Failed(Arc::new(LogError::OpDirectory(e)))
}

impl OpDirectory {
    /// `ops` is this Shard's keyspace in the Engine's Database, whose journal is persisted
    /// manually: the Canonical log is the authority, and [`catch_up`] replays what it lost.
    pub fn new(engine: &EngineInner, ops: Keyspace) -> Self {
        Self {
            path: engine.path.clone(),
            db: engine.db.clone(),
            ops,
            retention_ms: engine.config.log.op_id_retention.as_millis() as u64,
            inflight: Mutex::default(),
        }
    }

    pub fn applied_seq(&self) -> Result<u64, LogError> {
        Ok(self.ops.get(APPLIED)?.map_or(0, |v| u64_at(&v, 0)))
    }

    fn lookup(&self, op_id: &[u8], now_ms: u64) -> Result<Option<Record>, fjall::Error> {
        self.lookup_at(op_id, expired_through(now_ms, self.retention_ms))
    }

    /// `op_id`'s record unless expired: committed at or before `through`. A Shard with a
    /// Replication group passes the time its Applied position expires Op ids through (RS1).
    pub(crate) fn lookup_at(
        &self,
        op_id: &[u8],
        through: Option<u64>,
    ) -> Result<Option<Record>, fjall::Error> {
        let Some(v) = self.ops.get(op_key(op_id))? else {
            return Ok(None);
        };
        let record = Record {
            payload_hash: v[..32].try_into().unwrap(),
            ack: Ack {
                first_seq: u64_at(&v, 32),
                last_seq: u64_at(&v, 40),
            },
            committed_at: u64_at(&v, 48),
        };
        // Expired on read; the sweep deletes it later.
        Ok((!expired_by(record.committed_at, through)).then_some(record))
    }

    /// Whether an entry committed at `committed_at` is past retention at `now_ms`.
    pub(crate) fn expired(&self, committed_at: u64, now_ms: u64) -> bool {
        expired(committed_at, now_ms, self.retention_ms)
    }

    /// The retention period this Node's configuration sets (`log.op_id_retention`).
    pub(crate) fn retention_ms(&self) -> u64 {
        self.retention_ms
    }

    pub fn admit(
        &self,
        op_id: &[u8],
        payload_hash: [u8; 32],
        now_ms: u64,
    ) -> Result<Admission, AppendError> {
        let mut inflight = self.inflight.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(first) = inflight.get_mut(op_id) {
            if first.payload_hash != payload_hash {
                return Err(AppendError::OpIdConflict);
            }
            let (tx, rx) = oneshot::channel();
            first.waiters.push(tx);
            return Ok(Admission::Wait(rx));
        }
        match self.lookup(op_id, now_ms).map_err(failed)? {
            Some(r) if r.payload_hash == payload_hash => Ok(Admission::Recorded(r.ack)),
            Some(_) => Err(AppendError::OpIdConflict),
            None => {
                let (tx, rx) = oneshot::channel();
                inflight.insert(
                    op_id.to_owned(),
                    Inflight {
                        payload_hash,
                        waiters: vec![tx],
                    },
                );
                Ok(Admission::Submit(rx))
            }
        }
    }

    pub fn database(&self) -> &Database {
        &self.db
    }

    /// Stages committed outcomes `(op_id, payload_hash, ack, committed_at_ms)` and the applied
    /// Seq into `batch`.
    pub fn stage(
        &self,
        batch: &mut WriteBatch,
        outcomes: &[(&[u8], [u8; 32], Ack, u64)],
        applied_seq: u64,
    ) {
        for (op_id, hash, ack, committed_at) in outcomes {
            let value = [
                &hash[..],
                &ack.first_seq.to_le_bytes(),
                &ack.last_seq.to_le_bytes(),
                &committed_at.to_le_bytes(),
            ]
            .concat();
            batch.insert(&self.ops, op_key(op_id), value);
            batch.insert(&self.ops, expiry_key(*committed_at, op_id), Vec::new());
        }
        batch.insert(&self.ops, APPLIED, applied_seq.to_le_bytes().to_vec());
    }

    /// Commits a batch of directory writes.
    pub fn commit(&self, batch: WriteBatch) -> Result<(), fjall::Error> {
        batch.commit()?;
        // Hand the journal to the OS so a process crash loses nothing; a power cut may, and the
        // log replay on open restores it.
        self.db.persist(PersistMode::Buffer)
    }

    /// Resolves every caller waiting on `op_id`.
    pub fn resolve(&self, op_id: &[u8], outcome: &Result<Ack, AppendError>) {
        let first = self
            .inflight
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(op_id);
        for waiter in first.into_iter().flat_map(|f| f.waiters) {
            let _ = waiter.send(outcome.clone());
        }
    }

    /// Resolves every in-flight Op id with `error`: the writer can no longer resolve them.
    pub fn fail_all(&self, error: &AppendError) {
        let inflight =
            std::mem::take(&mut *self.inflight.lock().unwrap_or_else(|p| p.into_inner()));
        for waiter in inflight.into_values().flat_map(|f| f.waiters) {
            let _ = waiter.send(Err(error.clone()));
        }
    }

    /// Deletes up to `limit` entries expired `through` in one fjall batch. Returns `(deleted,
    /// examined)`; `examined == limit` means more may remain. Runs on the writer thread, like
    /// `record`, so an entry rewritten for a reused Op id is never deleted by a stale expiry key.
    pub fn sweep(
        &self,
        through: Option<u64>,
        limit: usize,
    ) -> Result<(usize, usize), fjall::Error> {
        let Some(cutoff) = through else {
            return Ok((0, 0));
        };
        let mut batch = self.db.batch();
        let (mut swept, mut examined) = (0, 0);
        for kv in self
            .ops
            .range(vec![EXPIRY]..expiry_key(cutoff.saturating_add(1), &[]))
            .take(limit)
        {
            let (key, _) = kv.into_inner()?;
            let at = u64::from_be_bytes(key[1..9].try_into().unwrap());
            let op_id = &key[9..];
            if let Some(v) = self.ops.get(op_key(op_id))? {
                if u64_at(&v, 48) == at {
                    batch.remove(&self.ops, op_key(op_id));
                    swept += 1;
                }
            }
            batch.remove(&self.ops, key);
            examined += 1;
        }
        batch.commit()?;
        Ok((swept, examined))
    }

    /// Rewrites the applied Seq unchanged and rotates the Operation memtable. fjall drops a
    /// flushed memtable from a keyspace's versions only at a rotation, under a watermark past
    /// the version its flush registered: the write moves the watermark past every flush landed
    /// so far, and makes the memtable non-empty, which a rotation needs (thoth-ng-ua7t).
    pub fn rotate_to_release(&self) -> Result<(), fjall::Error> {
        if let Some(applied) = self.ops.get(APPLIED)? {
            self.ops.insert(APPLIED, applied)?;
        }
        self.ops.rotate_memtable()?;
        Ok(())
    }

    /// Makes the directory durable, so the next open replays only the active log. The journal
    /// is the Engine's, so this syncs every Shard's directory writes so far.
    pub fn persist(&self) -> Result<(), fjall::Error> {
        self.db.persist(PersistMode::SyncData)
    }
}

/// Brings the Operation and PK directories up to the committed prefix by replaying the Batches
/// each has not applied, `chunk` Batches per fjall batch. A directory ahead of the log refuses to
/// open.
///
/// Each Op id entry keeps the commit time its BatchCommit logged, so a rebuild records what the
/// live directory recorded. A Pack whose newest commit is expired is not read, unless the PK
/// directory still needs its Puts: its Op id entries would read as absent, like entries the
/// sweep already deleted. `expired_through` judges that: by this Node's clock under the
/// configured retention, or, on a Shard with a Replication group, its durable Replication
/// checkpoint's, `None` while none is expired (RS4).
pub(crate) fn catch_up(
    shared: &Shared,
    origin_shard_id: u32,
    chunk: usize,
    expired_through: Option<u64>,
) -> Result<(), LogError> {
    let (ops, pk) = (&shared.ops, &shared.pk);
    let committed = shared.committed().seq;
    let ops_applied = ops.applied_seq()?;
    let pk_applied = pk.applied_seq()?;
    for (what, applied) in [("operation", ops_applied), ("PK", pk_applied)] {
        if applied > committed {
            return Err(LogError::Inconsistent {
                path: ops.path.clone(),
                reason: format!(
                    "{what} directory applied Seq {applied} beyond the committed Seq {committed}"
                ),
            });
        }
    }
    let from = ops_applied.min(pk_applied);
    if from < committed {
        // Each directory's applied Seq is that of the last Batch it took in the chunk, so a crash
        // mid-catch-up resumes.
        #[derive(Default)]
        struct Chunk {
            outcomes: Vec<(Vec<u8>, [u8; 32], Ack, u64)>,
            ops_seq: Option<u64>,
            writes: PkWrites,
            jobs: Vec<JobWrite>,
            pk_seq: Option<u64>,
            batches: usize,
        }
        let flush = |c: &mut Chunk| -> Result<(), LogError> {
            if c.ops_seq.is_none() && c.pk_seq.is_none() {
                return Ok(());
            }
            shared.engine.wait_for_room()?;
            let mut batch = ops.database().batch();
            if let Some(seq) = c.ops_seq {
                let outcomes: Vec<_> = c
                    .outcomes
                    .iter()
                    .map(|(op, h, a, t)| (&op[..], *h, *a, *t))
                    .collect();
                ops.stage(&mut batch, &outcomes, seq);
            }
            if let Some(seq) = c.pk_seq {
                pk.stage(&mut batch, &mut c.writes, &c.jobs, seq)?;
            }
            *c = Chunk::default();
            ops.commit(batch)?;
            shared.engine.note_batch();
            Ok(())
        };
        let mut c = Chunk::default();
        let mut start = None;
        let mut batch_writes = PkWrites::new();
        // The open Batch's Delete job records, if it is the engine's (ds2.39).
        let (mut batch_jobs, mut engine) = (Vec::new(), false);
        let mut result: Result<(), LogError> = Ok(());
        let mut replayed = 0u64;
        shared.replay(
            from + 1,
            u64::MAX,
            |p| p.last_seq <= pk_applied && expired_by(p.max_committed_at_ms, expired_through),
            |r| match &r.body {
                RecordBody::BatchStart(s) => {
                    start = Some((s.op_id.clone(), s.payload_hash, r.seq));
                    batch_writes.clear();
                    batch_jobs.clear();
                    engine = s.op_id.starts_with(super::RESERVED_OP_ID_PREFIX);
                }
                RecordBody::Put(p) => {
                    let key = DocKey {
                        origin_shard_id,
                        put_seq: r.seq,
                    };
                    batch_writes.insert(p.pk.clone(), Some(key));
                }
                RecordBody::DeleteById { pk } => {
                    batch_writes.insert(pk.clone(), None);
                }
                RecordBody::BatchCommit(commit) => {
                    if let (Some((op_id, hash, first_seq)), Ok(())) = (start.take(), &result) {
                        let ack = Ack {
                            first_seq,
                            last_seq: r.seq,
                        };
                        if r.seq > ops_applied {
                            c.outcomes.push((op_id, hash, ack, commit.committed_at_ms));
                            c.ops_seq = Some(r.seq);
                        }
                        if r.seq > pk_applied {
                            // Later Batches overwrite earlier ones: the map keeps the last write.
                            c.writes.extend(batch_writes.drain());
                            c.jobs.append(&mut batch_jobs);
                            c.pk_seq = Some(r.seq);
                        }
                        c.batches += 1;
                        replayed += 1;
                        if c.batches >= chunk {
                            result = flush(&mut c).and_then(|()| {
                                Ok(shared.fs.crash_point("ops.catch_up_flushed")?)
                            });
                        }
                    }
                }
                body => batch_jobs.extend(JobWrite::of(body).filter(|_| engine)),
            },
        )?;
        result?;
        // Skipped Packs count as applied too.
        if ops_applied < committed {
            c.ops_seq = Some(committed);
        }
        if pk_applied < committed {
            c.pk_seq = Some(committed);
        }
        flush(&mut c)?;
        tracing::info!(
            ops_applied,
            pk_applied,
            committed,
            replayed,
            "directories caught up from the log"
        );
    }
    pk.start(committed);
    Ok(())
}
