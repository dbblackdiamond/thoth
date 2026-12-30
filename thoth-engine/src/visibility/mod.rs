//! Visibility generations and delete-by-filter (ADR-0006).
//!
//! A [`VisibilityWorker`] consumes the committed log past `visibility_seq` and publishes the
//! next visibility generation `V` through the manifest:
//! - Every Put or DeleteById kills the key's previous Revision. The worker keeps its own
//!   lagging copy of the PK directory, the `vis` keyspace (pk -> DocKey as of
//!   `visibility_seq`), so it knows that Revision exactly without any lookup on the writer.
//!   A Revision killed by a DeleteById, or by a Put the Segments cover, joins `V.direct`; one
//!   killed by a Put no Segment covers yet joins a deferred run with that Put's Seq, and
//!   counts once the Segments cover the Put: a key never drops out of search while its new
//!   Revision is unindexed, nor shows twice once it is.
//! - A `DeleteByFilter` becomes a pending job; its `DeleteDocKeys` chunks become the job's runs,
//!   invisible until its `DeleteJobDone` moves them into `V.jobs` in one generation.
//! - Once runs of a set, or deferred runs, reach `visibility.consolidate_at_runs`, they merge
//!   (into the set's base; deferred ones into one, killers kept), ahead of the log, so ingest
//!   never lets them pile up.
//! - Between apply steps, once its last job record is applied, it resolves a pending job: the
//!   filter indexes answer for the Segments up to the job's snapshot cut S, and every Put's
//!   payload above them (a lagging Deriver, or no filter index at all), so indexing never
//!   stalls a job. A Revision in the Segments live at S and killed after it is matched on its
//!   Put instead (the `vis` keyspace lists it): it is excluded, so a merge or a Projection
//!   compaction may have dropped its row, and compaction keeps the Put while the job is
//!   pending, unless its key was deleted by id since (thoth-ng-5eyq.91). It keeps each match
//!   at or below S that is not dead now (ADR-0006) and appends the next `DeleteDocKeys` chunk,
//!   or its last one with `DeleteJobDone` in one Batch.
//!   Each chunk counts the keys the job deletes: the Revisions live at S (the `vis` keyspace
//!   names it now, or holds it as killed after S) that no earlier job deleted.
//!   Dropping the Shard interrupts a resolve before it appends anything; the reopened Shard
//!   resumes the job from its applied chunks. Only a Primary Replica's worker resolves (CL7): a
//!   Secondary Replica's applies the job's records as they arrive in its log.
//!
//! Each step stages and syncs its run files, publishes the generation, then applies the `vis`
//! keyspace with the Seq it reached. On open a keyspace behind the manifest replays forward
//! (the generation is already published); one ahead of it means the manifest went back, and
//! the worker refuses to open (`Inconsistent`).
//!
//! `Shard::open` runs a worker in the background ([`background`]) unless `visibility.interval`
//! is 0: Snapshot search, Delete jobs and compaction all wait for it (VG9).
mod runs;

pub(crate) use runs::{header as run_header, Runs};

use crate::config::EngineConfig;
use crate::derived::{DerivedError, DerivedFiles, Staging};
use crate::fs::FsError;
use crate::log::{Ack, AppendError, LogError, Shard, ShardHandle, Shared};
use crate::manifest::{
    FinishedJob, ManifestDelta, ManifestError, PendingJob, ReplicaRole, TombstoneRun, TombstoneSet,
    VisibilityState, VISIBILITY_DIR,
};
use crate::search::{decode_filter, encode_filter, put_matches, Filter, SearchError, Searcher};
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use thoth_format::{
    DeleteByFilter, DeleteDocKeys, DeleteJobDone, DocKey, FileHeader, LogRecord, Put, RecordBody,
};

#[derive(Debug, thiserror::Error)]
pub enum VisibilityError {
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Fs(#[from] FsError),
    #[error(transparent)]
    Derived(#[from] DerivedError),
    #[error(transparent)]
    Search(#[from] SearchError),
    #[error(transparent)]
    Append(#[from] AppendError),
    #[error("Delete job {job_id}: {reason}")]
    Job { job_id: u64, reason: String },
    #[error("the worker belongs to another Shard")]
    OtherShard,
    /// The Shard is closing: the step stopped before appending or publishing anything.
    #[error("the Shard is closing")]
    Interrupted,
}

impl VisibilityError {
    /// Whether only a reopen of the Shard clears it: a failed writer, a closed or in-doubt
    /// manifest store, or a `vis` keyspace ahead of the manifest.
    fn needs_reopened_shard(&self) -> bool {
        fn log(e: &LogError) -> bool {
            matches!(
                e,
                LogError::WriterStopped(_)
                    | LogError::Inconsistent { .. }
                    | LogError::Manifest(ManifestError::InDoubt(_) | ManifestError::Closed)
            )
        }
        match self {
            Self::Log(e) | Self::Derived(DerivedError::Log(e)) => log(e),
            Self::Append(AppendError::Failed(e)) => log(e),
            Self::Derived(
                DerivedError::Closed
                | DerivedError::Manifest(ManifestError::InDoubt(_) | ManifestError::Closed),
            ) => true,
            _ => false,
        }
    }
}

/// What one [`VisibilityWorker::step`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VisibilityStep {
    /// Consumed the log through `through` and published the generation.
    Applied {
        through: u64,
    },
    /// Merged a set's runs into its base.
    Consolidated,
    /// Moved deferred runs the Segments now cover into the direct exclusions.
    Activated,
    /// Appended a `DeleteDocKeys` chunk of `keys` keys.
    Resolved {
        job_id: u64,
        keys: usize,
    },
    /// Appended the job's `DeleteJobDone`, after its last chunk of `keys` keys (none if the
    /// chunk before was its last) in the same Batch; the next step activates it.
    Resolving {
        job_id: u64,
        keys: usize,
    },
    /// Appended an aborting `DeleteJobDone`: the job's predicate cannot be read any more, so
    /// the next step drops its chunks unseen and the jobs after it proceed.
    Aborted {
        job_id: u64,
        reason: String,
    },
    /// The job's next matches are in Seqs no Segment covers yet: it waits for the Deriver
    /// (`visibility.index_wait`).
    Waiting {
        job_id: u64,
    },
    Idle,
}

/// The `resolved_count` of a `DeleteJobDone` that aborts its job.
pub(crate) const ABORTED: u64 = u64::MAX;

/// A finished job's `finished_at_ms` until its BatchCommit is read.
const UNFINISHED: u64 = u64::MAX;

/// Gives the jobs `done` holds without a finish time that of the BatchCommit just read: the
/// one closing their `DeleteJobDone`'s Batch.
fn finish(done: &mut [(FinishedJob, bool)], committed_at_ms: u64) {
    for (j, _) in done
        .iter_mut()
        .filter(|(j, _)| j.finished_at_ms == UNFINISHED)
    {
        j.finished_at_ms = committed_at_ms;
    }
}

const ENTRY: u8 = b'p';
const APPLIED: &[u8] = b"m";
/// `c | put_seq (BE) -> kill_seq (LE)`: a Revision live at some pending job's cut and killed
/// (put over or deleted by id) after it, by the record at `kill_seq`. A Revision is killed
/// once, so one entry serves every job: those with a cut in `[put_seq, kill_seq)` count it.
const CUT_KILL: u8 = b'c';
/// `o | kill_seq (BE) | put_seq (BE)`: the `CUT_KILL` entries in kill order, so those no
/// pending job needs any more (killed at or before every pending cut) go in a walk over them.
const KILL_ORDER: u8 = b'o';
/// 64775f5's `k | job_id | put_seq`, one per pending job per kill (thoth-ng-knfu): removed at
/// open.
const OLD_CUT_KILL: u8 = b'k';

fn entry_key(pk: &[u8]) -> Vec<u8> {
    [&[ENTRY][..], pk].concat()
}

fn cut_kill_key(put_seq: u64) -> Vec<u8> {
    [&[CUT_KILL][..], &put_seq.to_be_bytes()].concat()
}

fn kill_order_key(kill_seq: u64, put_seq: u64) -> Vec<u8> {
    [
        &[KILL_ORDER][..],
        &kill_seq.to_be_bytes(),
        &put_seq.to_be_bytes(),
    ]
    .concat()
}

/// Notes `(prev, seq)` if a pending job's cut lies in `[prev, seq)`: the Revision `prev`,
/// killed by the record at `seq`, was live at that cut.
fn note_cut_kills(jobs: &[PendingJob], prev: Option<u64>, seq: u64, out: &mut Vec<(u64, u64)>) {
    let Some(prev) = prev else { return };
    if jobs
        .iter()
        .any(|j| prev <= j.snapshot_cut && j.snapshot_cut < seq)
    {
        out.push((prev, seq));
    }
}

/// The Seq of the record that killed the Revision `put_seq`, if `vis` notes it (`CUT_KILL`).
fn cut_kill(shared: &Shared, put_seq: u64) -> Result<Option<u64>, LogError> {
    let Some(v) = shared.vis.get(cut_kill_key(put_seq))? else {
        return Ok(None);
    };
    <[u8; 8]>::try_from(&v[..])
        .map(|b| Some(u64::from_le_bytes(b)))
        .map_err(|_| LogError::Inconsistent {
            path: shared.paths.root.clone(),
            reason: "visibility directory cut kill is not 8 bytes".into(),
        })
}

/// The `CUT_KILL` entries of the Revisions put in `[first, last]`, in put_seq order, as
/// `(put_seq, kill_seq)`.
fn cut_kills_in(
    shared: &Shared,
    first: u64,
    last: u64,
) -> impl Iterator<Item = Result<(u64, u64), LogError>> + '_ {
    let range = cut_kill_key(first.min(last + 1))..cut_kill_key(last + 1);
    shared.vis.range(range).map(|kv| {
        let (k, v) = kv.into_inner()?;
        let put_seq = k.get(1..).and_then(|b| b.try_into().ok());
        let kill = <[u8; 8]>::try_from(&v[..]).ok();
        let entry = put_seq.zip(kill);
        entry
            .map(|(p, k)| (u64::from_be_bytes(p), u64::from_le_bytes(k)))
            .ok_or_else(|| LogError::Inconsistent {
                path: shared.paths.root.clone(),
                reason: "visibility directory cut kill is not 8 bytes under a 9-byte key".into(),
            })
    })
}

/// The lowest pending cut: no `CUT_KILL` killed at or before it counts for any pending job.
fn oldest_cut(jobs: &[PendingJob]) -> Option<u64> {
    jobs.iter().map(|j| j.snapshot_cut).min()
}

/// How many of `keys`, the matches at or below `cut` of a job, the job deletes: the Revision
/// live at the cut of a document no earlier job deleted. Live at the cut is one `vis` names
/// now, or one killed after the cut (`CUT_KILL`); a key whose Put compaction dropped is
/// deleted, so only the latter. Jobs complete in order, so every earlier one is in `jobs`.
fn live_at_cut(
    shared: &Shared,
    m: &crate::manifest::Manifest,
    cut: u64,
    keys: &[(DocKey, Vec<u8>)],
) -> Result<u32, LogError> {
    let earlier = crate::log::view::Exclusions::new(m, &[&m.visibility.jobs], &[]);
    let mut n = 0;
    for (key, pk) in keys {
        if earlier.contains(shared, key.put_seq)? {
            continue;
        }
        let current = !pk.is_empty() && vis_get(shared, pk)?.is_some_and(|c| c.key == *key);
        if current || cut_kill(shared, key.put_seq)?.is_some_and(|kill| kill > cut) {
            n += 1;
        }
    }
    Ok(n)
}

/// A Primary key's Revision as of `visibility_seq`, and its predecessors that only deferred
/// entries exclude, oldest first, as `(put_seq, killer)`: a direct kill of the Revision takes
/// them along, so none shows again while its killer is excluded but uncovered.
#[derive(Debug, Clone)]
struct Current {
    key: DocKey,
    deferred: Vec<(u64, u64)>,
}

impl Current {
    fn new(key: DocKey) -> Self {
        Self {
            key,
            deferred: Vec::new(),
        }
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = self.key.encode().to_vec();
        for &(v, k) in &self.deferred {
            out.extend_from_slice(&v.to_le_bytes());
            out.extend_from_slice(&k.to_le_bytes());
        }
        out
    }

    fn decode(v: &[u8]) -> Option<Self> {
        let (key, rest) = v.split_at_checked(DocKey::ENCODED_LEN)?;
        if rest.len() % 16 != 0 {
            return None;
        }
        let word = |b: &[u8]| u64::from_le_bytes(b.try_into().expect("8 bytes"));
        Some(Self {
            key: DocKey::decode(key).ok()?,
            deferred: rest
                .as_chunks::<16>()
                .0
                .iter()
                .map(|c| (word(&c[..8]), word(&c[8..])))
                .collect(),
        })
    }
}

/// What a Put of `next`, or a DeleteById (`None`), does to the key's `prev`: a Revision whose
/// killer no Segment covers (past `coverage`) is deferred and joins the chain; any other kill
/// excludes it and its chain now.
fn supersede(
    prev: Option<Current>,
    next: Option<DocKey>,
    coverage: u64,
    killed: &mut Vec<u64>,
    deferred: &mut Vec<(u64, u64)>,
) -> Option<Current> {
    match (prev, next) {
        (Some(mut p), Some(n)) if n.put_seq > coverage => {
            let entry = (p.key.put_seq, n.put_seq);
            deferred.push(entry);
            p.deferred.push(entry);
            Some(Current {
                key: n,
                deferred: p.deferred,
            })
        }
        (Some(p), next) => {
            killed.push(p.key.put_seq);
            killed.extend(p.deferred.iter().map(|e| e.0));
            next.map(Current::new)
        }
        (None, next) => next.map(Current::new),
    }
}

fn vis_get(shared: &Shared, pk: &[u8]) -> Result<Option<Current>, LogError> {
    let Some(v) = shared.vis.get(entry_key(pk))? else {
        return Ok(None);
    };
    Current::decode(&v)
        .map(Some)
        .ok_or_else(|| LogError::Inconsistent {
            path: shared.paths.root.clone(),
            reason: "visibility directory entry is not a DocKey and its chain".into(),
        })
}

fn vis_applied(shared: &Shared) -> Result<u64, LogError> {
    applied_in(&shared.vis).map_err(|e| match e {
        Some(e) => e,
        None => LogError::Inconsistent {
            path: shared.paths.root.clone(),
            reason: "visibility directory applied Seq is not 8 bytes".into(),
        },
    })
}

fn applied_in(vis: &fjall::Keyspace) -> Result<u64, Option<LogError>> {
    match vis.get(APPLIED).map_err(|e| Some(e.into()))? {
        None => Ok(0),
        Some(v) => <[u8; 8]>::try_from(&v[..])
            .map(u64::from_le_bytes)
            .map_err(|_| None),
    }
}

/// The applied Seq `vis` holds at open, not necessarily synced: a malformed one counts as 0
/// here, and the worker refuses it.
pub(crate) fn applied_at_open(vis: &fjall::Keyspace) -> Result<u64, LogError> {
    match applied_in(vis) {
        Ok(seq) => Ok(seq),
        Err(None) => Ok(0),
        Err(Some(e)) => Err(e),
    }
}

/// Writes `overlay`, the `cut_kills` `(put_seq, kill_seq)`, the removal of the cut kills
/// killed in `unneeded` (inclusive: no pending job needs them) and the applied Seq to the `vis`
/// keyspace in one batch, journaled unsynced.
fn vis_apply(
    shared: &Shared,
    overlay: &HashMap<Vec<u8>, Option<Current>>,
    cut_kills: &[(u64, u64)],
    unneeded: Option<(u64, u64)>,
    applied: u64,
) -> Result<(), LogError> {
    let mut batch = shared.engine.db.batch();
    for (pk, current) in overlay {
        match current {
            Some(c) => batch.insert(&shared.vis, entry_key(pk), c.encode()),
            None => batch.remove(&shared.vis, entry_key(pk)),
        }
    }
    let kept = |kill: u64| unneeded.is_none_or(|(_, last)| kill > last);
    for &(put_seq, kill) in cut_kills.iter().filter(|k| kept(k.1)) {
        batch.insert(
            &shared.vis,
            cut_kill_key(put_seq),
            kill.to_le_bytes().to_vec(),
        );
        batch.insert(&shared.vis, kill_order_key(kill, put_seq), Vec::new());
    }
    if let Some((first, last)) = unneeded.filter(|(first, last)| first <= last) {
        let range = kill_order_key(first, 0)..=kill_order_key(last, u64::MAX);
        for kv in shared.vis.range(range) {
            let key = kv.key()?;
            let put_seq = key[9..].try_into().map(u64::from_be_bytes);
            let put_seq = put_seq.map_err(|_| LogError::Inconsistent {
                path: shared.paths.root.clone(),
                reason: "visibility directory kill order key is not 17 bytes".into(),
            })?;
            batch.remove(&shared.vis, key.to_vec());
            batch.remove(&shared.vis, cut_kill_key(put_seq));
        }
    }
    batch.insert(&shared.vis, APPLIED, applied.to_le_bytes().to_vec());
    batch.commit()?;
    shared.engine.note_batch();
    // Not synced here: a sync holds the journal every Shard's commits need (5bq). A crash may
    // lose this apply, and recovery replays it (VG3); compaction syncs before it counts (CC2).
    // Release: pairs with `sync_visibility`'s Acquire, after the commit.
    shared
        .vis_applied
        .fetch_max(applied, std::sync::atomic::Ordering::Release);
    Ok(())
}

/// Moves the deferred runs whose every killer `coverage` reaches into `direct`.
fn activate(v: &mut VisibilityState, coverage: u64) {
    let (active, waiting): (Vec<_>, Vec<_>) = v
        .deferred
        .drain(..)
        .partition(|d| d.activate_at <= coverage);
    v.deferred = waiting;
    v.direct.runs.extend(active.into_iter().map(|d| d.run));
}

/// Counts `chunk` into `job`'s progress if it is the next chunk; a chunk out of order is a
/// retry of one already counted.
fn absorb(job: &mut PendingJob, chunk: &DeleteDocKeys) -> bool {
    if chunk.chunk_id != job.chunks {
        return false;
    }
    let mut h = blake3::Hasher::new();
    h.update(&job.digest);
    for k in &chunk.doc_keys {
        h.update(&k.encode());
    }
    job.digest = h.finalize().as_bytes().to_vec();
    job.chunks += 1;
    // A chunk from before `live_count` counts every key.
    job.resolved += chunk
        .live_count
        .map_or(chunk.doc_keys.len() as u64, u64::from);
    let max = chunk.doc_keys.iter().map(|k| k.put_seq).max();
    job.last_put_seq = job.last_put_seq.max(max);
    true
}

/// Polls `f` on this thread until it completes. The log's append futures need no runtime.
fn block_on<F: Future>(f: F) -> F::Output {
    struct Unpark(std::thread::Thread);
    impl std::task::Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = std::task::Context::from_waker(&waker);
    let mut f = std::pin::pin!(f);
    loop {
        if let std::task::Poll::Ready(out) = f.as_mut().poll(&mut cx) {
            return out;
        }
        std::thread::park();
    }
}

/// How many `vis` entries the Shard holds for its Delete jobs' counts. For tests.
#[doc(hidden)]
pub fn cut_kill_entries(shard: &Shard) -> Result<usize, LogError> {
    let mut n = 0;
    for prefix in [CUT_KILL, KILL_ORDER] {
        for kv in shard.shared().vis.prefix([prefix]) {
            kv.key()?;
            n += 1;
        }
    }
    Ok(n)
}

/// The filter interpretation a `DeleteByFilter` carries: the Filter codec, version 1. Equality
/// and ranges compare values exactly, so no analyzer is involved.
const SCHEMA_V1: &[u8] = &[0x81, 0x01];

/// A `DeleteByFilter` cut meaning the Seq just before the command itself.
const CUT_AT_COMMAND: u64 = 0;

/// Appends a `DeleteByFilter` command: a Delete job over the Revisions live just before the
/// command, its snapshot cut. The filter must fit `text_index.max_filter_depth` and
/// `max_filter_leaves`. The Op id is the job's and the command does not depend on when it is
/// sent, so a retry inside the dedupe window returns the first outcome; the same job id with
/// another filter is an Op id conflict, so a job id runs once.
pub async fn submit_delete_job(
    shard: &Shard,
    config: &EngineConfig,
    job_id: u64,
    filter: &Filter,
) -> Result<Ack, VisibilityError> {
    let command = delete_job_command(config, job_id, filter)?;
    Ok(shard
        .append_engine_batch(&job_op_name(job_id), vec![command])
        .await?)
}

/// [`submit_delete_job`] that gives up before the writer, as [`Shard::append_batch_within`]
/// does on the Engine's budgets: it waits at most `wait` in all on the ingest bytes budget,
/// then the group-commit backlog. Still waiting then, it returns
/// `VisibilityError::Append(AppendError::Backpressure { retry_after: None })`: nothing was
/// appended, the Op id is not remembered and no budget units stay held. With a `wait` of zero
/// it is refused unless both admit it at once. It never waits on the Ingest throttle, as
/// `submit_delete_job` does not. Once the command is handed to the writer this is
/// `submit_delete_job`: the bound no longer applies.
///
/// Needs a tokio runtime with a timer, which `submit_delete_job` does not.
pub async fn submit_delete_job_within(
    shard: &Shard,
    config: &EngineConfig,
    job_id: u64,
    filter: &Filter,
    wait: std::time::Duration,
) -> Result<Ack, VisibilityError> {
    let command = delete_job_command(config, job_id, filter)?;
    Ok(shard
        .append_engine_batch_within(&job_op_name(job_id), vec![command], wait)
        .await?)
}

/// The engine Batch that submits a Delete job, by name (after the reserved Op id prefix) and
/// records, as [`submit_delete_job`] appends it: what a Shard with a Replication group's Primary
/// Replica proposes to its group instead (RS11).
pub fn delete_job_batch(
    config: &EngineConfig,
    job_id: u64,
    filter: &Filter,
) -> Result<(String, Vec<RecordBody>), VisibilityError> {
    let command = delete_job_command(config, job_id, filter)?;
    Ok((job_op_name(job_id), vec![command]))
}

/// The `DeleteByFilter` command of `job_id`, its filter checked against the configured limits.
fn delete_job_command(
    config: &EngineConfig,
    job_id: u64,
    filter: &Filter,
) -> Result<RecordBody, VisibilityError> {
    let predicate = encode_filter(filter);
    let text = &config.text_index;
    decode_filter(&predicate, text.max_filter_depth, text.max_filter_leaves)
        .map_err(|reason| VisibilityError::Job { job_id, reason })?;
    Ok(RecordBody::DeleteByFilter(DeleteByFilter {
        job_id,
        snapshot_cut: CUT_AT_COMMAND,
        schema: SCHEMA_V1.to_vec(),
        predicate,
    }))
}

/// The engine Batch name [`submit_delete_job`] appends `job_id`'s command under.
fn job_op_name(job_id: u64) -> String {
    format!("delete-job-{job_id}")
}

/// Whether `shard`'s Operation directory holds the command [`submit_delete_job`] appended for
/// `job_id`: the job was submitted, though the visibility worker may not have consumed it yet,
/// so it may be in none of the manifest's job lists. The directory forgets it once
/// `log.op_id_retention` passes after the commit (Shard clock); on a Shard with a Replication
/// group, once an entry applied expires it (RS1), whatever this Node's clock reads.
pub fn delete_job_submitted(shard: &Shard, job_id: u64) -> Result<bool, LogError> {
    shard.engine_batch_recorded(&job_op_name(job_id))
}

/// Builds the Shard's visibility generations and resolves its Delete jobs, one step at a time.
/// The Shard runs one of its own unless `visibility.interval` is 0 (VG9). Workers of a Shard
/// take turns: each step and each open holds the Shard's `visibility_turn`.
pub struct VisibilityWorker {
    files: DerivedFiles,
    config: EngineConfig,
    searcher: Option<Arc<Searcher>>,
    header: FileHeader,
    next_run: u64,
    /// Identifies the Shard the worker was opened on.
    store: Arc<crate::manifest::ManifestStore>,
    /// The Delete job waiting for the Segments to cover more of it.
    wait: Option<Wait>,
    /// Seq of the last job record this worker appended (at open, the committed Seq): a job
    /// resolves ahead of the log only once that is applied, so each chunk resumes after the
    /// last one.
    appended: u64,
    /// This step's pending job waited for the Segments.
    job_waited: bool,
}

#[derive(Debug, Clone, Copy)]
struct Wait {
    job_id: u64,
    /// The job's Seqs the Segments covered when last checked, and since when (Shard clock,
    /// ms) that has not advanced.
    covered: u64,
    since_ms: u64,
    /// Every match at or below `covered` is resolved: until coverage moves, a step need not
    /// read the indexes again.
    drained: bool,
}

impl VisibilityWorker {
    /// Removes staging an earlier run left, and brings the `vis` keyspace to the manifest's
    /// `visibility_seq`. With a `searcher` holding the filter definitions a job reads, its
    /// covered Segments resolve through the filter indexes; otherwise through the payloads.
    pub fn new(
        shard: &Shard,
        searcher: Option<Arc<Searcher>>,
        config: EngineConfig,
    ) -> Result<Self, VisibilityError> {
        Self::open(&shard.handle(), searcher, config)
    }

    fn open(
        h: &ShardHandle,
        searcher: Option<Arc<Searcher>>,
        config: EngineConfig,
    ) -> Result<Self, VisibilityError> {
        let _turn = lock(&h.shared.visibility_turn);
        let files = DerivedFiles::of(&h.shared);
        let fs = &*files.fs;
        let dir = files.root.join(VISIBILITY_DIR);
        fs.create_dir_all(&dir)?;
        let names = fs.list(&dir)?;
        let staged: Vec<&String> = names.iter().filter(|n| n.ends_with(".tmp")).collect();
        for n in &staged {
            fs.remove(&dir.join(n))?;
        }
        if !staged.is_empty() {
            fs.sync_dir(&dir)?;
        }
        let pin = h
            .shared
            .manifests
            .pin()
            .expect("an open Shard has a manifest");
        let m = pin.manifest();
        let on_disk = names.iter().filter_map(|n| {
            n.strip_prefix("run-")?
                .split('.')
                .next()?
                .parse::<u64>()
                .ok()
        });
        let listed = m.visibility.files().map(|r| r.run_id);
        let next_run = on_disk.chain(listed).max().map_or(1, |id| id + 1);
        let header = run_header(m);
        let w = Self {
            files,
            config,
            searcher,
            header,
            next_run,
            store: Arc::clone(&h.shared.manifests),
            wait: None,
            appended: h.shared.committed_seq(),
            job_waited: false,
        };
        // shortcut: 64775f5's entries are dropped, not converted: a job pending across the
        // upgrade undercounts the Revisions killed after its cut; fine while only dev Shards
        // hold them.
        let mut batch = h.shared.engine.db.batch();
        for kv in h.shared.vis.prefix([OLD_CUT_KILL]) {
            batch.remove(&h.shared.vis, kv.key().map_err(LogError::from)?.to_vec());
        }
        if !batch.is_empty() {
            batch.commit().map_err(LogError::from)?;
            h.shared.engine.note_batch();
        }
        w.recover(&h.shared, m)?;
        Ok(w)
    }

    /// Brings the `vis` keyspace to `visibility_seq` without producing exclusions. Every Put
    /// replayed keeps its predecessor in the chain, as if no Segment covered it: a later
    /// direct kill then excludes it again at worst. Compaction keeps every Put past the
    /// durable applied Seq (`Shared::vis_durable`), so the replay reads them all. It notes the
    /// cut kills the jobs `m` lists pending need, and drops those none needs once a job completes.
    fn recover(
        &self,
        shared: &Shared,
        m: &crate::manifest::Manifest,
    ) -> Result<(), VisibilityError> {
        let visibility_seq = m.derived_checkpoints.visibility_seq;
        let pending = &m.visibility.pending_jobs;
        let mut applied = vis_applied(shared)?;
        if applied > visibility_seq {
            // `vis` is applied only after its generation is durable: the manifest went back.
            // Rebuilding from the log would miss the Puts compaction has dropped since.
            return Err(VisibilityError::Log(LogError::Inconsistent {
                path: shared.paths.root.clone(),
                reason: format!(
                    "visibility directory applied through Seq {applied}, past the manifest's \
                     visibility_seq {visibility_seq}"
                ),
            }));
        }
        while applied < visibility_seq {
            let through =
                (applied + u64::from(self.config.visibility.step_records)).min(visibility_seq);
            let mut overlay: HashMap<Vec<u8>, Option<Current>> = HashMap::new();
            let mut failed = None;
            let (mut killed, mut deferred) = (Vec::new(), Vec::new());
            let (mut cut_kills, mut done) = (Vec::new(), Vec::new());
            shared.replay(
                applied + 1,
                through,
                |_| false,
                |r| {
                    if r.seq > through || failed.is_some() {
                        return;
                    }
                    let (pk, next) = match &r.body {
                        RecordBody::Put(p) => (&p.pk, Some(self.key(r.seq))),
                        RecordBody::DeleteById { pk } => (pk, None),
                        RecordBody::DeleteJobDone(d)
                            if !pending.iter().any(|j| j.job_id == d.job_id) =>
                        {
                            return done.push(d.job_id);
                        }
                        _ => return,
                    };
                    let prev = match overlay.remove(pk) {
                        Some(c) => c,
                        None => match vis_get(shared, pk) {
                            Ok(c) => c,
                            Err(e) => {
                                failed = Some(e);
                                return;
                            }
                        },
                    };
                    let prev_seq = prev.as_ref().map(|c| c.key.put_seq);
                    note_cut_kills(pending, prev_seq, r.seq, &mut cut_kills);
                    let now = supersede(prev, next, 0, &mut killed, &mut deferred);
                    overlay.insert(pk.clone(), now);
                },
            )?;
            if let Some(e) = failed {
                return Err(e.into());
            }
            // Not knowing the jobs pending at `applied`, it walks every kill up to the cuts.
            let unneeded = (!done.is_empty()).then(|| (0, oldest_cut(pending).unwrap_or(u64::MAX)));
            vis_apply(shared, &overlay, &cut_kills, unneeded, through)?;
            applied = through;
        }
        Ok(())
    }

    fn key(&self, put_seq: u64) -> DocKey {
        DocKey {
            origin_shard_id: self.header.origin_shard_id,
            put_seq,
        }
    }

    fn take_run(&mut self) -> u64 {
        self.next_run += 1;
        self.next_run - 1
    }

    /// Consumes the log, or consolidates, or resolves a Delete job, or reports idle.
    pub fn step(&mut self, shard: &Shard) -> Result<VisibilityStep, VisibilityError> {
        self.step_on(&shard.handle(), &|| false)
    }

    /// [`Self::step`], in turn with the Shard's other workers.
    fn step_on(
        &mut self,
        h: &ShardHandle,
        stopped: &dyn Fn() -> bool,
    ) -> Result<VisibilityStep, VisibilityError> {
        let _turn = lock(&h.shared.visibility_turn);
        self.step_in_turn(h, stopped)
    }

    fn step_in_turn(
        &mut self,
        h: &ShardHandle,
        stopped: &dyn Fn() -> bool,
    ) -> Result<VisibilityStep, VisibilityError> {
        let shared = &*h.shared;
        if !Arc::ptr_eq(&shared.manifests, &self.store) {
            return Err(VisibilityError::OtherShard);
        }
        let pin = shared
            .manifests
            .pin()
            .expect("an open Shard has a manifest");
        let m = pin.manifest();
        // Above every run the manifest lists, whoever wrote it.
        let listed = m.visibility.files().map(|r| r.run_id).max().unwrap_or(0);
        self.next_run = self.next_run.max(listed + 1);
        let from = m.derived_checkpoints.visibility_seq;
        // A failed `vis` apply, this worker's or another's, left it behind the generation:
        // stepping on would look predecessors up in stale state.
        self.recover(shared, m)?;
        let coverage = m.segment_coverage();
        let committed = shared.committed_seq();
        self.job_waited = false;
        // Only the Primary Replica appends a job's records (CL7); elsewhere they are shipped.
        // A Shard with a Replication group appends none: its Primary Replica proposes them to
        // its group ([`Self::next_job_batch`], INVARIANTS.md RS11).
        let resolves = m.replica.role == ReplicaRole::PrimaryReplica && !m.replicated;
        // Before any apply: under steady ingest the log is never all consumed, and the runs
        // piled up, each walked by every search's liveness check (thoth-ng-fotu).
        let limit = self.config.visibility.consolidate_at_runs as usize;
        for jobs in [false, true] {
            let v = &m.visibility;
            let set = if jobs { &v.jobs } else { &v.direct };
            if set.runs.len() >= limit {
                return self.consolidate(shared, v, jobs);
            }
        }
        if m.visibility.deferred.len() >= limit {
            return self.consolidate_deferred(shared, &m.visibility, coverage);
        }
        if committed > from {
            // Under steady ingest the log is never all consumed: a pending job resolves
            // between apply steps, else every job waits for ingest to stop (ADR-0007).
            if let Some(job) = m.visibility.pending_jobs.first().filter(|_| resolves) {
                if self.appended <= from {
                    match self.resolve(h, m, job, stopped)? {
                        VisibilityStep::Waiting { .. } => self.job_waited = true,
                        step => return Ok(step),
                    }
                }
            }
            let through = committed.min(from + u64::from(self.config.visibility.step_records));
            return self.apply(shared, &m.visibility, from, through, coverage);
        }
        if m.visibility
            .deferred
            .iter()
            .any(|d| d.activate_at <= coverage)
        {
            return self.activate(shared, &m.visibility, coverage);
        }
        match m.visibility.pending_jobs.first().filter(|_| resolves) {
            Some(job) => {
                let step = self.resolve(h, m, job, stopped)?;
                self.job_waited = matches!(step, VisibilityStep::Waiting { .. });
                Ok(step)
            }
            None => Ok(VisibilityStep::Idle),
        }
    }

    fn staging(&self, shared: &Shared) -> Staging {
        Staging::new(
            Arc::clone(&self.files.fs),
            self.files.root.clone(),
            Arc::clone(&shared.manifests),
        )
    }

    fn write_run(
        &mut self,
        staging: &mut Staging,
        put_seqs: impl IntoIterator<Item = u64>,
    ) -> Result<TombstoneRun, DerivedError> {
        self.write_entries(staging, put_seqs.into_iter().map(|s| (s, 0)), false)
    }

    fn write_entries(
        &mut self,
        staging: &mut Staging,
        entries: impl IntoIterator<Item = (u64, u64)>,
        deferred: bool,
    ) -> Result<TombstoneRun, DerivedError> {
        let id = self.take_run();
        runs::write(
            staging,
            self.header,
            self.config.visibility.run_block_keys,
            id,
            entries,
            deferred,
            self.files.read_chunk,
        )
    }

    /// Moves the deferred runs `coverage` activates into `direct`, and publishes.
    fn activate(
        &mut self,
        shared: &Shared,
        base: &VisibilityState,
        coverage: u64,
    ) -> Result<VisibilityStep, VisibilityError> {
        let mut v = base.clone();
        v.generation += 1;
        activate(&mut v, coverage);
        shared.publish(ManifestDelta {
            visibility: Some(v),
            ..Default::default()
        })?;
        Ok(VisibilityStep::Activated)
    }

    /// Consumes `(from, through]`: exclusions, job commands, chunks and completions. A Put
    /// past `coverage` excludes its predecessor through a deferred run, active once the
    /// Segments cover it.
    fn apply(
        &mut self,
        shared: &Shared,
        base: &VisibilityState,
        from: u64,
        through: u64,
        coverage: u64,
    ) -> Result<VisibilityStep, VisibilityError> {
        let mut v = base.clone();
        v.generation += 1;
        let mut overlay: HashMap<Vec<u8>, Option<Current>> = HashMap::new();
        let mut killed: Vec<u64> = Vec::new();
        let mut deferred: Vec<(u64, u64)> = Vec::new();
        let mut job_keys: HashMap<u64, Vec<u64>> = HashMap::new();
        let mut cut_kills: Vec<(u64, u64)> = Vec::new();
        // Completed jobs, whether each aborted, and its finish time once its BatchCommit is read.
        let mut done: Vec<(FinishedJob, bool)> = Vec::new();
        let mut failed: Option<LogError> = None;
        shared.replay(
            from + 1,
            through,
            |_| false,
            |r: &LogRecord| {
                if r.seq > through || failed.is_some() {
                    return;
                }
                // The put_seq of the Revision it kills.
                let mut kill = |pk: &[u8], next: Option<DocKey>| {
                    let prev = match overlay.remove(pk) {
                        Some(c) => c,
                        None => match vis_get(shared, pk) {
                            Ok(c) => c,
                            Err(e) => {
                                failed = Some(e);
                                return None;
                            }
                        },
                    };
                    let prev_seq = prev.as_ref().map(|c| c.key.put_seq);
                    let now = supersede(prev, next, coverage, &mut killed, &mut deferred);
                    overlay.insert(pk.to_vec(), now);
                    prev_seq
                };
                let prev = match &r.body {
                    RecordBody::Put(p) => kill(&p.pk, Some(self.key(r.seq))),
                    RecordBody::DeleteById { pk } => kill(pk, None),
                    _ => None,
                };
                note_cut_kills(&v.pending_jobs, prev, r.seq, &mut cut_kills);
                match &r.body {
                    RecordBody::DeleteByFilter(c) => {
                        let known = v.completed_jobs.contains(&c.job_id)
                            || v.pending_jobs.iter().any(|j| j.job_id == c.job_id);
                        if !known {
                            v.pending_jobs.push(PendingJob {
                                job_id: c.job_id,
                                snapshot_cut: match c.snapshot_cut {
                                    CUT_AT_COMMAND => r.seq - 1,
                                    cut => cut,
                                },
                                command_seq: r.seq,
                                predicate: c.predicate.clone(),
                                schema: c.schema.clone(),
                                chunks: 0,
                                resolved: 0,
                                digest: vec![0; 32],
                                last_put_seq: None,
                                runs: Vec::new(),
                            });
                        }
                    }
                    RecordBody::DeleteDocKeys(c) => {
                        let Some(job) = v.pending_jobs.iter_mut().find(|j| j.job_id == c.job_id)
                        else {
                            return;
                        };
                        if done.iter().any(|d| d.0.job_id == c.job_id) || !absorb(job, c) {
                            return;
                        }
                        job_keys
                            .entry(c.job_id)
                            .or_default()
                            .extend(c.doc_keys.iter().map(|k| k.put_seq));
                    }
                    RecordBody::DeleteJobDone(d)
                        if v.pending_jobs.iter().any(|j| j.job_id == d.job_id)
                            && !done.iter().any(|e| e.0.job_id == d.job_id) =>
                    {
                        let aborted = d.resolved_count == ABORTED;
                        let job = FinishedJob {
                            job_id: d.job_id,
                            resolved: if aborted { 0 } else { d.resolved_count },
                            finished_at_ms: UNFINISHED,
                        };
                        done.push((job, aborted));
                    }
                    RecordBody::BatchCommit(c) => finish(&mut done, c.committed_at_ms),
                    _ => {}
                }
            },
        )?;
        if let Some(e) = failed {
            return Err(e.into());
        }
        // A step may end inside a Batch: its BatchCommit, committed already, is past `through`.
        if done.iter().any(|(j, _)| j.finished_at_ms == UNFINISHED) {
            shared.replay_while(
                through + 1,
                u64::MAX,
                |_| false,
                |r| match &r.body {
                    RecordBody::BatchCommit(c) => {
                        finish(&mut done, c.committed_at_ms);
                        false
                    }
                    _ => true,
                },
            )?;
        }
        let done_ids: Vec<u64> = done.iter().map(|(j, _)| j.job_id).collect();
        let mut staging = self.staging(shared);
        killed.sort_unstable();
        killed.dedup();
        if !killed.is_empty() {
            let run = self.write_run(&mut staging, killed)?;
            v.direct.runs.push(run);
        }
        deferred.sort_unstable();
        deferred.dedup_by_key(|e| e.0);
        if !deferred.is_empty() {
            let activate_at = deferred.iter().map(|e| e.1).max().expect("not empty");
            let run = self.write_entries(&mut staging, deferred, true)?;
            v.deferred
                .push(crate::manifest::DeferredRun { run, activate_at });
        }
        activate(&mut v, coverage);
        let mut job_ids: Vec<u64> = job_keys.keys().copied().collect();
        job_ids.sort_unstable();
        for id in job_ids {
            let mut keys = job_keys.remove(&id).expect("listed");
            keys.sort_unstable();
            keys.dedup();
            let run = self.write_run(&mut staging, keys)?;
            let job = v
                .pending_jobs
                .iter_mut()
                .find(|j| j.job_id == id)
                .expect("chunks only of pending jobs");
            job.runs.push(run);
        }
        for (finished, aborted) in done {
            let id = finished.job_id;
            let i = v
                .pending_jobs
                .iter()
                .position(|j| j.job_id == id)
                .expect("done only of pending jobs");
            let job = v.pending_jobs.remove(i);
            match aborted {
                true => v.aborted_jobs.push(id),
                false => v.jobs.runs.extend(job.runs),
            }
            v.completed_jobs.push(id);
            v.finished_jobs.push(finished);
        }
        // Only a finished job moves the oldest cut up. Every cut kill left was killed after
        // the oldest cut pending at `from`, so the walk starts past it.
        let unneeded = (!done_ids.is_empty()).then(|| {
            let first = oldest_cut(&base.pending_jobs).map_or(from, |c| c + 1);
            (first, oldest_cut(&v.pending_jobs).unwrap_or(u64::MAX))
        });
        self.files.fs.crash_point("visibility.runs_synced")?;
        staging.commit()?;
        shared.publish(ManifestDelta {
            visibility: Some(v),
            visibility_seq: Some(through),
            sums: staging.sums(),
            ..Default::default()
        })?;
        drop(staging);
        self.files.fs.crash_point("visibility.published")?;
        vis_apply(shared, &overlay, &cut_kills, unneeded, through)?;
        self.files.fs.crash_point("visibility.directory_applied")?;
        Ok(VisibilityStep::Applied { through })
    }

    /// Merges the base and runs of `direct` or `jobs` into one new base.
    fn consolidate(
        &mut self,
        shared: &Shared,
        base: &VisibilityState,
        jobs: bool,
    ) -> Result<VisibilityStep, VisibilityError> {
        let mut v = base.clone();
        v.generation += 1;
        let set: &mut TombstoneSet = if jobs { &mut v.jobs } else { &mut v.direct };
        let inputs: Vec<TombstoneRun> = set.files().cloned().collect();
        let refs: Vec<&TombstoneRun> = inputs.iter().collect();
        let mut staging = self.staging(shared);
        let mut failed = None;
        let (fs, root) = (Arc::clone(&self.files.fs), self.files.root.clone());
        let runs = Runs {
            fs: &*fs,
            root: &root,
            header: self.header,
        };
        let merged = runs
            .merged(&refs)?
            .map_while(|k| k.map_err(|e| failed = Some(e)).ok());
        let run = self.write_run(&mut staging, merged)?;
        if let Some(e) = failed {
            return Err(e.into());
        }
        let run_id = run.run_id;
        set.base = Some(run.clone());
        set.runs.clear();
        self.files.fs.crash_point("visibility.consolidated")?;
        staging.commit()?;
        shared.cache_consolidated(&runs, &run, &inputs)?;
        let published = shared.publish(ManifestDelta {
            visibility: Some(v),
            sums: staging.sums(),
            ..Default::default()
        });
        if published.is_err() {
            shared.forget_run(run_id);
        }
        published?;
        drop(staging);
        Ok(VisibilityStep::Consolidated)
    }

    /// Merges the deferred runs into one, killers kept: the entries `coverage` reaches move
    /// into `direct`, as an activation moves whole runs, and the rest stay deferred. Search
    /// counts each entry by its own killer wherever it sits, so nothing it sees changes.
    fn consolidate_deferred(
        &mut self,
        shared: &Shared,
        base: &VisibilityState,
        coverage: u64,
    ) -> Result<VisibilityStep, VisibilityError> {
        let mut v = base.clone();
        v.generation += 1;
        let runs = Runs {
            fs: &*self.files.fs,
            root: &self.files.root,
            header: self.header,
        };
        // shortcut: held whole, about the upserts the Segments have not covered yet (the
        // throttle bounds that lag); a k-way merge of entries if that ever grows large.
        let mut entries = Vec::new();
        for d in &v.deferred {
            runs.entries(&d.run, d.run.first, d.run.last, |s, k| entries.push((s, k)))?;
        }
        // A Revision in two runs counts from its earliest killer, as a search sees it.
        entries.sort_unstable();
        entries.dedup_by_key(|e| e.0);
        let (active, waiting): (Vec<_>, Vec<_>) =
            entries.into_iter().partition(|e| e.1 <= coverage);
        let mut staging = self.staging(shared);
        v.deferred.clear();
        if !active.is_empty() {
            let run = self.write_entries(&mut staging, active, true)?;
            v.direct.runs.push(run);
        }
        if let Some(activate_at) = waiting.iter().map(|e| e.1).max() {
            let run = self.write_entries(&mut staging, waiting, true)?;
            v.deferred
                .push(crate::manifest::DeferredRun { run, activate_at });
        }
        self.files.fs.crash_point("visibility.consolidated")?;
        staging.commit()?;
        shared.publish(ManifestDelta {
            visibility: Some(v),
            sums: staging.sums(),
            ..Default::default()
        })?;
        drop(staging);
        Ok(VisibilityStep::Consolidated)
    }

    /// Notes that the Segments cover `job_id` through `covered`, restarting its wait when that
    /// advanced, and returns whether it keeps waiting: until coverage has not advanced for
    /// `visibility.index_wait`.
    fn keeps_waiting(&mut self, shared: &Shared, job_id: u64, covered: u64) -> bool {
        let now = shared.clock.now_ms();
        let w = match self.wait {
            Some(w) if w.job_id == job_id && w.covered >= covered => w,
            _ => Wait {
                job_id,
                covered,
                since_ms: now,
                drained: false,
            },
        };
        self.wait = Some(w);
        std::time::Duration::from_millis(now.saturating_sub(w.since_ms))
            < self.config.visibility.index_wait
    }

    /// Appends the next chunk of `job`'s resolved keys, or its completion.
    fn resolve(
        &mut self,
        h: &ShardHandle,
        m: &crate::manifest::Manifest,
        job: &PendingJob,
        stopped: &dyn Fn() -> bool,
    ) -> Result<VisibilityStep, VisibilityError> {
        let (batch, step) = self.resolution(&h.shared, m, job, stopped)?;
        if let Some((op, records)) = batch {
            self.appended = block_on(h.append_engine_batch(&op, records))?.last_seq;
        }
        Ok(step)
    }

    /// The engine Batch that resolves `job` next, by its name and records, and the step it
    /// makes: a chunk of its resolved keys, its completion, both, or its abort; none while it
    /// waits for the Segments.
    #[allow(clippy::type_complexity)]
    fn resolution(
        &mut self,
        shared: &Shared,
        m: &crate::manifest::Manifest,
        job: &PendingJob,
        stopped: &dyn Fn() -> bool,
    ) -> Result<(Option<(String, Vec<RecordBody>)>, VisibilityStep), VisibilityError> {
        let fail = |reason: String| VisibilityError::Job {
            job_id: job.job_id,
            reason,
        };
        let text = &self.config.text_index;
        let filter = match job.schema == SCHEMA_V1 {
            false => Err("an unknown filter schema".to_string()),
            true => decode_filter(
                &job.predicate,
                text.max_filter_depth,
                text.max_filter_leaves,
            ),
        };
        let filter = match filter {
            Ok(f) => f,
            Err(reason) => {
                tracing::warn!(job_id = job.job_id, reason, "aborting a Delete job");
                let done = RecordBody::DeleteJobDone(DeleteJobDone {
                    job_id: job.job_id,
                    resolved_count: ABORTED,
                    outcome_digest: [0; 32],
                });
                let op = format!("delete-job-{}-done", job.job_id);
                let step = VisibilityStep::Aborted {
                    job_id: job.job_id,
                    reason,
                };
                return Ok((Some((op, vec![done])), step));
            }
        };
        let cut = job.snapshot_cut;
        let limit = self.config.visibility.delete_chunk_keys as usize;
        let after = job.last_put_seq.unwrap_or(0);
        // Every match at or below S, dead or not: a Revision superseded after S may be
        // excluded only through a deferred entry, and excluding a dead one again is harmless
        // (ADR-0006).
        let mut keys = Vec::new();
        // Up to here the filter indexes answer; past it, the payloads.
        let mut indexed_to = 0;
        let searcher = self.searcher.clone().filter(|s| s.filter_ready(m, &filter));
        if let Some(searcher) = &searcher {
            indexed_to = m.segment_coverage().min(cut);
            let drained = self
                .wait
                .is_some_and(|w| w.job_id == job.job_id && w.drained && w.covered == indexed_to);
            if drained && indexed_to < cut && self.keeps_waiting(shared, job.job_id, indexed_to) {
                return Ok((None, VisibilityStep::Waiting { job_id: job.job_id }));
            }
            // The Revisions live at the cut and killed after it, matching on their Puts: they
            // are excluded, so a merge or a Projection compaction may have dropped their rows
            // and the indexes miss them (thoth-ng-5eyq.89). Merged with the indexes' matches
            // in put_seq order, one held at a time; one the indexes found too counts once.
            // `killed(bound)` walks no entry past `bound`, the index match about to be taken,
            // and none once the chunk is full: every entry walked is at or below the chunk's
            // last key, where the next chunk resumes, so a job walks each once.
            let origin_shard_id = self.header.origin_shard_id;
            let mut entries = cut_kills_in(shared, after + 1, indexed_to).peekable();
            let mut missing = 0u64;
            let mut killed = |bound: u64| -> Result<Option<(DocKey, Vec<u8>)>, VisibilityError> {
                let within =
                    |e: &Result<(u64, u64), LogError>| e.as_ref().map_or(true, |e| e.0 <= bound);
                while let Some(entry) = entries.next_if(within) {
                    if stopped() {
                        return Err(VisibilityError::Interrupted);
                    }
                    let (put_seq, kill) = entry?;
                    if kill <= cut {
                        continue;
                    }
                    let key = DocKey {
                        origin_shard_id,
                        put_seq,
                    };
                    // shortcut: a Revision whose key was deleted by id after the cut has lost
                    // its Put to compaction, and its match is unknown; thoth-ng-5eyq.91.
                    let Some(r) = shared.read_put_in(m, key)? else {
                        missing += 1;
                        continue;
                    };
                    let put = Put {
                        pk: r.pk,
                        vectors: Vec::new(),
                        payload_encoding: r.payload_encoding,
                        payload: r.payload,
                    };
                    if put_matches(&filter, &put) {
                        return Ok(Some((key, put.pk)));
                    }
                }
                Ok(None)
            };
            // shortcut: each chunk evaluates the filter on every Segment again; resuming
            // within the matches is thoth-ng-ds2.36.
            'segments: for s in searcher.segment_matches(m, &filter)? {
                if s.first_seq > indexed_to || s.last_seq <= after {
                    continue;
                }
                for o in &s.ordinals {
                    let key = s.rowset.doc_key(o).map_err(SearchError::from)?;
                    if key.put_seq > indexed_to {
                        break;
                    }
                    if key.put_seq <= after {
                        continue;
                    }
                    if stopped() {
                        return Err(VisibilityError::Interrupted);
                    }
                    while let Some(k) = killed(key.put_seq)? {
                        if k.0 != key {
                            keys.push(k);
                            if keys.len() == limit {
                                break 'segments;
                            }
                        }
                    }
                    // Its pk lets the writer retire it (ds2.39); a Put compaction dropped is
                    // dead already, and has nothing to retire.
                    let pk = shared
                        .read_put_in(m, key)?
                        .map(|r| r.pk)
                        .unwrap_or_default();
                    keys.push((key, pk));
                    if keys.len() == limit {
                        break 'segments;
                    }
                }
            }
            while keys.len() < limit {
                let Some(k) = killed(indexed_to)? else { break };
                keys.push(k);
            }
            if missing > 0 {
                tracing::debug!(
                    job_id = job.job_id,
                    missing,
                    "Revisions killed after a Delete job's cut skipped: their Puts are gone"
                );
            }
        }
        let uncovered = indexed_to < cut;
        let wait =
            searcher.is_some() && uncovered && self.keeps_waiting(shared, job.job_id, indexed_to);
        if keys.is_empty() && wait {
            if let Some(w) = &mut self.wait {
                w.drained = true;
            }
            return Ok((None, VisibilityStep::Waiting { job_id: job.job_id }));
        }
        if keys.len() < limit && uncovered && !wait {
            // The Seqs no Segment covers, with no filter index to wait for or a Deriver that
            // stopped advancing: every Put's payload, in order, never past the cut.
            let mut interrupted = false;
            shared.replay_while(
                indexed_to.max(after) + 1,
                cut,
                |_| false,
                |r| {
                    if let RecordBody::Put(p) = &r.body {
                        if put_matches(&filter, p) {
                            keys.push((self.key(r.seq), p.pk.clone()));
                        }
                    }
                    interrupted = stopped();
                    keys.len() < limit && !interrupted
                },
            )?;
            if interrupted {
                return Err(VisibilityError::Interrupted);
            }
        }
        // A chunk's keys ascend past the last one resolved, which is where the next resumes.
        debug_assert!(
            keys.iter()
                .try_fold(after, |prev, k| (k.0.put_seq > prev).then_some(k.0.put_seq))
                .is_some(),
            "a Delete job chunk's keys do not ascend past {after}"
        );
        // Every match is read: the job's last chunk and its DeleteJobDone go in one Batch, so
        // the job costs one apply step less (z90).
        let (n, last) = (keys.len(), keys.len() < limit && !wait);
        let (mut end, mut records) = (job.clone(), Vec::new());
        let mut op = format!("delete-job-{}-done", job.job_id);
        if n > 0 {
            op = format!("delete-job-{}-chunk-{}", job.job_id, job.chunks);
            let live_count = Some(live_at_cut(shared, m, cut, &keys)?);
            let (doc_keys, pks) = keys.into_iter().unzip();
            let chunk = DeleteDocKeys {
                job_id: job.job_id,
                chunk_id: job.chunks,
                doc_keys,
                pks,
                live_count,
            };
            absorb(&mut end, &chunk);
            records.push(RecordBody::DeleteDocKeys(chunk));
        }
        if last {
            records.push(RecordBody::DeleteJobDone(DeleteJobDone {
                job_id: job.job_id,
                resolved_count: end.resolved,
                outcome_digest: end
                    .digest
                    .try_into()
                    .map_err(|_| fail("digest of other length".into()))?,
            }));
        }
        let job_id = job.job_id;
        let step = match last {
            true => VisibilityStep::Resolving { job_id, keys: n },
            false => VisibilityStep::Resolved { job_id, keys: n },
        };
        Ok((Some((op, records)), step))
    }

    /// A worker that only resolves Delete jobs, for [`Self::next_job_batch`]: its filter
    /// definitions are the Shard's schema's, as the Shard's own worker's are.
    pub fn for_jobs(shard: &Shard, config: EngineConfig) -> Result<Self, VisibilityError> {
        let h = shard.handle();
        let searcher = Arc::new(Searcher::of_schema(&h.shared, &config));
        Self::open(&h, Some(searcher), config)
    }

    /// On a Shard with a Replication group, whose Replicas append no job record of their own
    /// (CL7, RS11): the engine Batch its Primary Replica proposes to the group next for its
    /// first pending Delete job, by name (after [`RESERVED_OP_ID_PREFIX`]) and records, as
    /// [`Self::step`] would append it on a Shard without one; none while the Visibility
    /// generation has not consumed Seq `consumed` (every job record the caller knows of), no
    /// job is pending, or the job waits for the Segments. Appends nothing and publishes
    /// nothing; stops at `stopped` as a step does.
    ///
    /// [`RESERVED_OP_ID_PREFIX`]: crate::log::RESERVED_OP_ID_PREFIX
    pub fn next_job_batch(
        &mut self,
        shard: &Shard,
        consumed: u64,
        stopped: &dyn Fn() -> bool,
    ) -> Result<Option<(String, Vec<RecordBody>)>, VisibilityError> {
        let shared = shard.shared();
        let _turn = lock(&shared.visibility_turn);
        if !Arc::ptr_eq(&shared.manifests, &self.store) {
            return Err(VisibilityError::OtherShard);
        }
        let pin = shard.pin();
        let m = pin.manifest();
        // `vis` as the generation has it, for the counts (`live_at_cut`).
        self.recover(shared, m)?;
        let Some(job) = m.visibility.pending_jobs.first() else {
            return Ok(None);
        };
        if m.derived_checkpoints.visibility_seq < consumed {
            return Ok(None);
        }
        Ok(self.resolution(shared, m, job, stopped)?.0)
    }
}

/// Whether `shard`'s committed manifest lists a pending Delete job: in memory, no read.
pub fn delete_jobs_pending(shard: &Shard) -> bool {
    (shard.shared().manifests.current()).is_some_and(|m| !m.visibility.pending_jobs.is_empty())
}

fn lock(m: &std::sync::Mutex<()>) -> std::sync::MutexGuard<'_, ()> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

fn jobs_pending(h: &ShardHandle) -> bool {
    h.shared
        .manifests
        .current()
        .is_some_and(|m| !m.visibility.pending_jobs.is_empty())
}

/// The Shard's own visibility worker: steps back to back while there is work and polls every
/// `visibility.interval` when idle; after an apply step that caught up with the log it waits
/// `visibility.apply_interval`, so steps under ingest batch their flushes. After a failure or a panic it reopens the worker (its
/// `recover` brings `vis` back to the manifest), waiting the interval doubled per consecutive
/// failure up to 64 times it; each failure counts in `failures`, logged at most once a minute.
/// An error only a reopened Shard clears ends it, logged once. Returns once `stop` is dropped.
/// Its Searcher reads the schema's filter definitions, so a Delete job resolves the Segments
/// they cover through the indexes and waits for the rest, reading their payloads only once
/// indexing stalls (`visibility.index_wait`).
pub(crate) fn background(
    h: &ShardHandle,
    config: EngineConfig,
    stop: &std::sync::mpsc::Receiver<()>,
    failures: &::metrics::Counter,
) {
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::mpsc::{RecvTimeoutError, TryRecvError};
    use std::time::{Duration, Instant};
    let (interval, apply_interval) = (config.visibility.interval, config.visibility.apply_interval);
    let step_records = u64::from(config.visibility.step_records);
    let mut worker: Option<VisibilityWorker> = None;
    let (mut wait, mut failed_in_a_row) = (Duration::ZERO, 0u32);
    let mut logged: Option<Instant> = None;
    while let Err(RecvTimeoutError::Timeout) = stop.recv_timeout(wait) {
        let from = h
            .shared
            .manifests
            .current()
            .map_or(0, |m| m.derived_checkpoints.visibility_seq);
        let step = catch_unwind(AssertUnwindSafe(|| {
            let w = match &mut worker {
                Some(w) => w,
                None => {
                    let searcher = Arc::new(Searcher::of_schema(&h.shared, &config));
                    worker.insert(VisibilityWorker::open(h, Some(searcher), config.clone())?)
                }
            };
            w.step_on(h, &|| {
                matches!(stop.try_recv(), Err(TryRecvError::Disconnected))
            })
        }));
        let what = match step {
            Ok(Ok(step)) => {
                failed_in_a_row = 0;
                wait = match step {
                    VisibilityStep::Idle | VisibilityStep::Waiting { .. } => interval,
                    // Caught up with the log: let more gather, so the next step's flushes
                    // serve more records. A full step leaves a backlog: no wait. Nor does a
                    // Delete job pending, resolved next, else each of its records would cost
                    // a wait; unless it waits for the Segments. A Shard with a Replication
                    // group resolves through its Primary Replica's resolver, which this worker
                    // does not know: every Replica skips the wait while a job is pending (VG9).
                    VisibilityStep::Applied { through }
                        if through < from + step_records
                            && (!jobs_pending(h)
                                || worker.as_ref().is_some_and(|w| w.job_waited)) =>
                    {
                        apply_interval
                    }
                    _ => Duration::ZERO,
                };
                continue;
            }
            Ok(Err(VisibilityError::Interrupted)) => return,
            Ok(Err(error)) if error.needs_reopened_shard() => {
                failures.increment(1);
                tracing::error!(%error, "the visibility worker stopped; reopen the Shard");
                return;
            }
            Ok(Err(error)) => error.to_string(),
            Err(_) => "a visibility step panicked".to_string(),
        };
        failures.increment(1);
        worker = None;
        if logged.is_none_or(|t| t.elapsed() >= Duration::from_secs(60)) {
            tracing::warn!(
                what,
                failed_in_a_row,
                "visibility step failed; reopening the worker"
            );
            logged = Some(Instant::now());
        }
        wait = interval * (1 << failed_in_a_row.min(6));
        failed_in_a_row += 1;
    }
}
