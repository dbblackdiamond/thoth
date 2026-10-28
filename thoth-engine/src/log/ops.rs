//! The Operation directory: Op id -> (payload hash, outcome, commit time), on a fjall keyspace
//! (ADR-0004). Derived state: rebuilt from the Canonical log past its applied Seq on open.
//!
//! Keys: `o | op_id` -> `payload_hash 32 | first_seq u64 | last_seq u64 | committed_at_ms u64`
//! (LE); `e | committed_at_ms u64 BE | op_id` -> empty, the expiry index the sweep walks; `m` ->
//! the last Seq applied (LE), written in the same fjall batch as the entries it covers.
use super::{Ack, AppendError, LogError, Shared};
use crate::config::EngineConfig;
use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use thoth_format::RecordBody;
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

struct Record {
    payload_hash: [u8; 32],
    ack: Ack,
    committed_at: u64,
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

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn failed(e: fjall::Error) -> AppendError {
    AppendError::Failed(Arc::new(LogError::OpDirectory(e)))
}

impl OpDirectory {
    /// The fjall journal is persisted manually: the Canonical log is the authority, and
    /// [`catch_up`] replays whatever the directory lost.
    pub fn open(path: &Path, config: &EngineConfig) -> Result<Self, LogError> {
        // The op cache budget is split between fjall's block cache and the memtable.
        let half = config.memory.op_cache_bytes / 2;
        let db = Database::builder(path)
            .cache_size(half)
            .manual_journal_persist(true)
            .worker_threads(config.log.op_directory_worker_threads as usize)
            .open()?;
        let ops = db.keyspace("ops", || {
            KeyspaceCreateOptions::default().max_memtable_size(half)
        })?;
        Ok(Self {
            path: path.to_owned(),
            db,
            ops,
            retention_ms: config.log.op_id_retention.as_millis() as u64,
            inflight: Mutex::default(),
        })
    }

    pub fn applied_seq(&self) -> Result<u64, LogError> {
        Ok(self.ops.get(APPLIED)?.map_or(0, |v| u64_at(&v, 0)))
    }

    fn lookup(&self, op_id: &[u8], now_ms: u64) -> Result<Option<Record>, fjall::Error> {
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
        Ok((!self.expired(record.committed_at, now_ms)).then_some(record))
    }

    /// Whether an entry committed at `committed_at` is past retention at `now_ms`.
    fn expired(&self, committed_at: u64, now_ms: u64) -> bool {
        now_ms >= committed_at.saturating_add(self.retention_ms)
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

    /// Records committed outcomes `(op_id, payload_hash, ack, committed_at_ms)` and advances the
    /// applied Seq, in one fjall batch.
    pub fn record(
        &self,
        outcomes: &[(&[u8], [u8; 32], Ack, u64)],
        applied_seq: u64,
    ) -> Result<(), fjall::Error> {
        let mut batch = self.db.batch();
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

    /// Deletes up to `limit` expired entries in one fjall batch. Returns `(deleted, examined)`;
    /// `examined == limit` means more may remain. Runs on the writer thread, like `record`, so an
    /// entry rewritten for a reused Op id is never deleted by a stale expiry key.
    pub fn sweep(&self, now_ms: u64, limit: usize) -> Result<(usize, usize), fjall::Error> {
        let Some(cutoff) = now_ms.checked_sub(self.retention_ms) else {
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

    /// Makes the directory durable, so the next open replays only the active log.
    pub fn persist(&self) -> Result<(), fjall::Error> {
        self.db.persist(PersistMode::SyncData)
    }
}

/// Brings the directory up to the committed prefix by replaying the Batches it has not applied.
///
/// Each entry keeps the commit time its BatchCommit logged, so a rebuild records what the live
/// directory recorded. A Pack whose newest commit is past retention is not read at all: its
/// entries would read as absent, like entries the sweep already deleted.
pub(crate) fn catch_up(shared: &Shared, chunk: usize) -> Result<(), LogError> {
    let ops = &shared.ops;
    let applied = ops.applied_seq()?;
    let committed = shared.committed().seq;
    if applied > committed {
        return Err(LogError::Inconsistent {
            path: ops.path.clone(),
            reason: format!(
                "operation directory applied Seq {applied} beyond the committed Seq {committed}"
            ),
        });
    }
    if applied == committed {
        return Ok(());
    }
    let now = shared.clock.now_ms();
    // Each write carries the applied Seq of its last Batch, so a crash mid-catch-up resumes.
    let flush = |pending: &mut Vec<(Vec<u8>, [u8; 32], Ack, u64)>,
                 applied: u64|
     -> Result<(), fjall::Error> {
        let outcomes: Vec<_> = pending
            .iter()
            .map(|(op, h, a, t)| (&op[..], *h, *a, *t))
            .collect();
        ops.record(&outcomes, applied)?;
        pending.clear();
        Ok(())
    };
    let mut start = None;
    let mut pending = Vec::with_capacity(chunk);
    let mut result: Result<(), LogError> = Ok(());
    let mut replayed = 0u64;
    shared.replay(
        applied + 1,
        |p| ops.expired(p.max_committed_at_ms, now),
        |r| match &r.body {
            RecordBody::BatchStart(s) => start = Some((s.op_id.clone(), s.payload_hash, r.seq)),
            RecordBody::BatchCommit(c) => {
                if let (Some((op_id, hash, first_seq)), Ok(())) = (start.take(), &result) {
                    let ack = Ack {
                        first_seq,
                        last_seq: r.seq,
                    };
                    pending.push((op_id, hash, ack, c.committed_at_ms));
                    replayed += 1;
                    if pending.len() >= chunk {
                        result = flush(&mut pending, r.seq)
                            .map_err(LogError::from)
                            .and_then(|()| Ok(shared.fs.crash_point("ops.catch_up_flushed")?));
                    }
                }
            }
            _ => {}
        },
    )?;
    result?;
    // Skipped Packs count as applied too.
    flush(&mut pending, committed)?;
    tracing::info!(
        applied,
        committed,
        replayed,
        "operation directory caught up from the log"
    );
    Ok(())
}
