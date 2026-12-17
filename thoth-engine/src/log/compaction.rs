//! Canonical compaction (ADR-0005): rewrites seq-adjacent Packs without their Dead revisions.
//!
//! A run pins the committed manifest, selects inputs whose Seqs are all at or below
//! `pk_directory_seq`, asks the writer for output Pack ids (it seals or rotates the active log
//! past them, so every output id stays below `active_pack_id`), stages those ids, streams the
//! inputs block by block into new Packs, renames them into place, and publishes the swap, which
//! also moves the readers' view forward. The inputs stay on disk until no pin reaches
//! them (GC keeps the predecessor manifest, so they go one publish later).
//!
//! What an output keeps, in Seq order, with every DocKey unchanged:
//! - a Put the PK directory names as current, or one superseded past the drop floor
//!   ([`job_floor`]: a pending Delete job's cut, the Segments' coverage); any other superseded
//!   or deleted Put is dropped;
//! - a DeleteById, unless the merge includes the Shard's oldest Pack: an older Put of the same
//!   key may live outside the merge, and a PK directory rebuilt from the Packs would resurrect
//!   it;
//! - DeleteByFilter, DeleteDocKeys and DeleteJobDone always: Delete job recovery (ds2.8) replays
//!   them;
//! - a Batch's BatchStart and BatchCommit, unless every mutation of the Batch was dropped and its
//!   Op id is past `log.op_id_retention`: the Operation directory's rebuild then reads it as
//!   absent, exactly as when it skips a Pack past retention (L6).
//!
//! Outputs split at Batch boundaries once they reach `log.seal_size_bytes`, so each holds whole
//! Batches. When everything is dropped, one footer-only Pack still covers the inputs' Seqs.
//!
//! Projection chunks compact on the same worker and pool ([`Compactor::compact_projections`]):
//! a chunk whose rows the visibility generation excludes reach
//! `compaction.dead_fraction_trigger`, or a run of seq-adjacent chunks inside one Segment whose
//! files of each field fit `projection.chunk_bytes` together, is rewritten over the same Seqs
//! as one chunk with only the other rows, under a fresh generation, and swapped in one publish;
//! GC removes the old files.
use super::pack::{self, FrameKind, PackBlocks, PackBuilder};
use super::writer::Message;
use super::{LogError, PackInfo, Shared};
use crate::config::EngineConfig;
use crate::derived::{DerivedError, DerivedFiles, Staging};
use crate::manifest::{Manifest, ManifestDelta, Pin, ProjectionChunk};
use metrics::{Counter, Gauge};
use roaring::RoaringTreemap;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex, MutexGuard};
use thoth_format::limits::FRAME_HEAD_BYTES;
use thoth_format::{
    peek_frame, peek_frame_head, DocKey, FieldProjection, FileHeader, FormatError, LogRecord,
    RecordBody, RecordKind,
};

/// What one call to [`super::Shard::compact`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactionOutcome {
    /// No trigger fired on Packs at or below `pk_directory_seq`.
    Idle,
    /// The compaction pool could not hold the next block's buffers, or the Shard closes:
    /// nothing was published, and the next run tries again.
    BackedOff,
    Compacted(CompactionReport),
    /// Seq-adjacent Projection chunks (one whose dead rows reached the trigger, or a run small
    /// enough to merge) were replaced by `added`, over the same Seqs with only the live rows: no
    /// files when none was live.
    ProjectionCompacted {
        removed: Vec<ProjectionChunk>,
        added: ProjectionChunk,
        rows: u64,
        dead_rows: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionReport {
    /// Input Pack ids, in Seq order.
    pub inputs: Vec<u64>,
    pub outputs: Vec<PackInfo>,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub puts_in: u64,
    /// Dead revisions dropped.
    pub dead_puts: u64,
    pub records_in: u64,
    pub records_out: u64,
}

/// The compaction pool (`memory.compaction_bytes`), engine-wide: every Shard's seals and
/// compactions hold it through a [`PoolHold`] each. A seal reports what it holds and is never
/// refused: the writer must seal. Compaction reserves before it allocates and backs off when its
/// reservation does not fit beside everyone else's bytes.
pub(crate) struct CompactionPool {
    budget: u64,
    /// Bytes held by all holders.
    held: Mutex<u64>,
    gauge: Gauge,
}

impl CompactionPool {
    pub fn new(budget: u64, gauge: Gauge) -> Self {
        gauge.set(0.0);
        Self {
            budget,
            held: Mutex::new(0),
            gauge,
        }
    }
}

/// One holder's share of the [`CompactionPool`]: a writer's seals, or a Shard's compactions.
#[doc(hidden)]
pub struct PoolHold {
    pool: Arc<CompactionPool>,
    mine: Mutex<u64>,
}

impl PoolHold {
    pub(crate) fn new(pool: &Arc<CompactionPool>) -> Self {
        Self {
            pool: Arc::clone(pool),
            mine: Mutex::new(0),
        }
    }

    /// Makes this holder's share `bytes`; unless `force`, only if it fits the budget beside
    /// every other holder's. Returns whether it did.
    fn set(&self, bytes: u64, force: bool) -> bool {
        let mut held = self.pool.held.lock().unwrap_or_else(|p| p.into_inner());
        let mut mine = self.mine.lock().unwrap_or_else(|p| p.into_inner());
        let others = *held - *mine;
        if !force && others + bytes > self.pool.budget {
            return false;
        }
        *held = others + bytes;
        *mine = bytes;
        self.pool.gauge.set(*held as f64);
        true
    }

    /// A seal's buffers: never refused.
    pub(crate) fn set_seal(&self, bytes: u64) {
        self.set(bytes, true);
    }

    /// A compaction's reservation: refused when it does not fit.
    pub(crate) fn try_hold(&self, bytes: u64) -> bool {
        self.set(bytes, false)
    }
}

impl Drop for PoolHold {
    fn drop(&mut self) {
        self.set(0, true);
    }
}

pub(crate) struct CompactionMetrics {
    runs: Counter,
    backoffs: Counter,
    bytes_in: Counter,
    bytes_out: Counter,
    dead_ratio: Gauge,
}

impl CompactionMetrics {
    pub fn new() -> Self {
        use super::metric_names::*;
        Self {
            runs: metrics::counter!(COMPACTION_RUNS),
            backoffs: metrics::counter!(COMPACTION_BACKOFFS),
            bytes_in: metrics::counter!(COMPACTION_BYTES_IN),
            bytes_out: metrics::counter!(COMPACTION_BYTES_OUT),
            dead_ratio: metrics::gauge!(COMPACTION_DEAD_RATIO),
        }
    }
}

pub(crate) struct Compactor {
    shared: Arc<Shared>,
    writer: mpsc::Sender<Message>,
    config: EngineConfig,
    pool: PoolHold,
    metrics: CompactionMetrics,
    /// One run at a time, manual or background; holds the run's memory between runs.
    state: Mutex<State>,
    /// Set as the Shard closes: a run under way stops at its next input block, its outputs
    /// removed, publishing nothing, so the close waits for no whole run (thoth-ng-yyyx.96).
    pub(super) closing: AtomicBool,
}

#[derive(Default)]
struct State {
    /// Dead-fraction estimates by Pack id.
    estimates: HashMap<u64, Estimate>,
    /// Pack id -> trigger runs left to skip it, after its compaction failed or backed off.
    skipped: HashMap<u64, u32>,
    /// Reserved output ids no file was ever created under: reused before asking the writer.
    spare: Vec<u64>,
    /// Projection chunk `(first_seq, last_seq, generation)` -> its counted rows.
    chunks: HashMap<(u64, u64, u64), ChunkCount>,
    /// Projection chunk `(first_seq, last_seq, generation)` -> its files' lengths, in `fields`
    /// order.
    chunk_lens: HashMap<(u64, u64, u64), Vec<u64>>,
    /// The manifest of the last chunk selection that found nothing due.
    chunks_idle_at: Option<u64>,
}

/// A Projection chunk's rows over all its files, the excluded ones among them, and the
/// exclusions in its Seq range when counted.
#[derive(Debug, Clone, Copy)]
struct ChunkCount {
    rows: u64,
    dead: u64,
    excluded: u64,
}

/// Generations of compacted chunks: the pinned manifest's id with this bit, apart from the
/// Segment ids builds use, so a compaction never renames over a file any root references.
/// Below 2^47, as the Projection cache key needs.
const COMPACTED_GENERATION: u64 = 1 << 46;

fn chunk_key(c: &ProjectionChunk) -> (u64, u64, u64) {
    (c.first_seq, c.last_seq, c.generation)
}

/// Counts `chunk`'s rows over all its files and the `excluded` ones among them, reading only
/// each file's presence bitmap; `n` is the exclusions in its Seq range.
fn count_rows(
    files: &DerivedFiles,
    chunk: &ProjectionChunk,
    excluded: &RoaringTreemap,
    n: u64,
) -> Result<ChunkCount, DerivedError> {
    let (mut rows, mut dead) = (0, 0);
    for &f in &chunk.fields {
        let path = files.root.join(chunk.field_path(f));
        let file = files.fs.open(&path)?;
        let seqs = FieldProjection::put_seqs(file.len(), |at, buf| file.read_at(at, buf)).map_err(
            |e| match e {
                thoth_format::RowError::Read(e) => DerivedError::from(e),
                thoth_format::RowError::Format(error) => DerivedError::Corrupt { path, error },
            },
        )?;
        for s in seqs {
            rows += 1;
            dead += u64::from(excluded.contains(s));
        }
    }
    Ok(ChunkCount {
        rows,
        dead,
        excluded: n,
    })
}

/// A Pack's sampled dead fraction.
#[derive(Debug, Clone, Copy)]
struct Estimate {
    /// [`Fate::Dropped`] over checked Puts; `None` when the Pack has no Put.
    fraction: Option<f64>,
    /// Superseded but held for a pending Delete job ([`Fate::Held`]), over checked Puts.
    held: f64,
    /// Estimated Puts in the Pack.
    puts: f64,
    /// Committed Seq when sampled.
    at_seq: u64,
    /// The drop floor ([`job_floor`]) when sampled.
    floor: u64,
}

impl Estimate {
    /// Whether the fraction may have reached `trigger` since: every later mutation drops at
    /// most one of the Pack's current Puts, and a risen floor, or a DeleteById of a held key,
    /// at most every held one. A fallen floor (a Deriver attached, a derived rollback) needs
    /// nothing: it only lowers the fraction, and an estimate at the trigger is sampled again.
    fn may_reach(&self, trigger: f64, committed_seq: u64, floor: u64) -> bool {
        let moved = floor > self.floor || committed_seq > self.at_seq;
        let freed = if moved { self.held } else { 0.0 };
        self.fraction.is_some_and(|f| {
            f + freed + committed_seq.saturating_sub(self.at_seq) as f64 / self.puts.max(1.0)
                >= trigger
        })
    }
}

/// What a run does with a Put.
enum Fate {
    /// Its key's Current revision: kept.
    Current,
    /// Superseded past the floor: kept for a pending Delete job or the Deriver.
    Held,
    /// A Dead revision no pending job holds: dropped.
    Dropped,
}

/// The Seq up to which compaction may drop superseded Puts: a pending job resolves its
/// matches live at its cut from the payloads (VG5), and a Revision whose successor the
/// Segments do not cover yet is still the one search shows (VG2), so the Deriver must still
/// find it in the Packs. `derived`: a Deriver is attached or Segments exist; without derived
/// state nothing reads the Packs for it.
fn job_floor(m: &Manifest, horizon: u64, derived: bool) -> u64 {
    // Projections cover what the Segments do (`publish_built`); `index_seq` is never set.
    let coverage = if derived {
        m.segment_coverage()
    } else {
        horizon
    };
    m.visibility
        .pending_jobs
        .iter()
        .map(|j| j.snapshot_cut)
        .fold(horizon.min(coverage), u64::min)
}

/// Why a run stopped early.
enum Stop {
    BackOff,
    Closing,
    Failed(LogError),
}

impl<E: Into<LogError>> From<E> for Stop {
    fn from(e: E) -> Self {
        Stop::Failed(e.into())
    }
}

const POINTS: [&str; 2] = ["compaction.pack_synced", "compaction.dir_synced"];

/// The outputs being written: a new one starts only when a kept frame needs it, so none is ever
/// empty past the first, and each covers its predecessor's end + 1 up to its successor's start.
struct Outputs<'a> {
    fs: &'a dyn crate::fs::Fs,
    segments: &'a std::path::Path,
    config: &'a crate::config::PackConfig,
    template: FileHeader,
    ids: std::iter::Copied<std::slice::Iter<'a, u64>>,
    builder: PackBuilder<'a>,
    done: Vec<pack::Built>,
    /// The current output reached its size at a Batch end: the next kept frame starts another.
    split_due: bool,
}

impl<'a> Outputs<'a> {
    /// The builder for a kept frame at `seq`, once it holds the BatchStart the frame's Batch
    /// still owes the output.
    fn keep(
        &mut self,
        start: &mut Option<(u64, Vec<u8>)>,
        seq: u64,
    ) -> Result<&mut PackBuilder<'a>, LogError> {
        if self.split_due {
            let first_seq = start.as_ref().map_or(seq, |(seq, _)| *seq);
            let next = FileHeader {
                pack_id: self
                    .ids
                    .next()
                    .expect("a split is due only with an id left"),
                first_seq,
                ..self.template
            };
            let next = PackBuilder::create(self.fs, self.segments, &next, self.config)?;
            let full = std::mem::replace(&mut self.builder, next);
            self.done.push(full.finish(self.fs, first_seq - 1, POINTS)?);
            self.split_due = false;
        }
        if let Some((seq, bytes)) = start.take() {
            self.builder.add(&bytes, seq, FrameKind::Other)?;
        }
        Ok(&mut self.builder)
    }

    /// After each Batch, kept or dropped: outputs split at Batch boundaries past `target` bytes.
    fn batch_end(&mut self, target: u64) {
        self.split_due = self.builder.len() >= target && self.ids.len() > 0;
    }

    /// Finishes the last output at `last_seq`; returns the outputs and the ids left unused.
    fn finish(self, last_seq: u64) -> Result<(Vec<pack::Built>, Vec<u64>), LogError> {
        let mut done = self.done;
        done.push(self.builder.finish(self.fs, last_seq, POINTS)?);
        Ok((done, self.ids.collect()))
    }
}

/// Block indices in an order that spreads any prefix across the whole range (bit reversal).
fn spread(n: usize) -> impl Iterator<Item = usize> {
    let size = n.next_power_of_two();
    let bits = size.trailing_zeros();
    (0..size)
        .map(move |j| {
            if bits == 0 {
                0
            } else {
                j.reverse_bits() >> (usize::BITS - bits)
            }
        })
        .filter(move |&i| i < n)
}

impl Compactor {
    pub fn new(
        shared: Arc<Shared>,
        writer: mpsc::Sender<Message>,
        config: EngineConfig,
        pool: PoolHold,
    ) -> Self {
        Self {
            shared,
            writer,
            config,
            pool,
            metrics: CompactionMetrics::new(),
            state: Mutex::default(),
            closing: AtomicBool::new(false),
        }
    }

    fn lock_run(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn pin(&self) -> Pin {
        self.shared
            .manifests
            .pin()
            .expect("an open Shard always has a committed manifest")
    }

    /// Compacts what a trigger selects, if anything. Packs whose last run failed or backed off
    /// sit out `compaction.failed_input_skip_runs` runs, so other candidates get their turn.
    pub fn compact(&self) -> Result<CompactionOutcome, LogError> {
        let mut state = self.lock_run();
        state.skipped.retain(|_, runs| {
            *runs -= 1;
            *runs > 0
        });
        // Before the pin: the pin then lists every job the visibility directory has consumed.
        self.shared.sync_visibility()?;
        let horizon = self.shared.compaction_horizon();
        let pin = self.pin();
        let horizon = horizon.min(pin.manifest().retained_seq());
        let Some(inputs) = self.select(&mut state, pin.manifest(), horizon)? else {
            return Ok(CompactionOutcome::Idle);
        };
        let outcome = self.run(&mut state, &pin, horizon, inputs.clone());
        if !matches!(outcome, Ok(CompactionOutcome::Compacted(_))) {
            let runs = self.config.compaction.failed_input_skip_runs;
            if runs > 0 {
                state
                    .skipped
                    .extend(inputs.iter().map(|p| (p.pack_id, runs)));
            }
        }
        outcome
    }

    /// Compacts exactly `pack_ids`: listed, seq-adjacent, and all at or below
    /// `pk_directory_seq`, or the run is refused.
    pub fn compact_packs(&self, pack_ids: &[u64]) -> Result<CompactionOutcome, LogError> {
        let mut state = self.lock_run();
        self.shared.sync_visibility()?;
        let horizon = self.shared.compaction_horizon();
        let pin = self.pin();
        let m = pin.manifest();
        // Read from the manifest the run pins, so a pin taken after the horizon still binds.
        let horizon = horizon.min(m.retained_seq());
        let refuse = |why: String| Err(LogError::CompactionRefused(why));
        let Some(start) = pack_ids
            .first()
            .and_then(|id| m.packs.iter().position(|p| p.pack_id == *id))
        else {
            return refuse(format!("{pack_ids:?} does not start with a listed Pack"));
        };
        let inputs = m.packs[start..].iter().take(pack_ids.len());
        if !inputs
            .clone()
            .map(|p| p.pack_id)
            .eq(pack_ids.iter().copied())
        {
            return refuse(format!("{pack_ids:?} are not seq-adjacent listed Packs"));
        }
        let inputs: Vec<PackInfo> = inputs.cloned().collect();
        let last = inputs.last().expect("non-empty").last_seq;
        if last > horizon {
            return refuse(format!(
                "inputs reach Seq {last}, past the compaction horizon {horizon} \
                 (pk_directory_seq, the visibility directory's durable Seq and the retention \
                 pins' Seqs)"
            ));
        }
        self.run(&mut state, &pin, horizon, inputs)
    }

    /// The inputs a trigger selects among Packs at or below `horizon`, skipped ones excluded:
    /// the Pack with the largest estimated dead fraction at or above
    /// `compaction.dead_fraction_trigger`, else the first `compaction.small_pack_count_trigger`
    /// seq-adjacent Packs of at most `compaction.small_pack_max_bytes`.
    fn select(
        &self,
        state: &mut State,
        m: &Manifest,
        horizon: u64,
    ) -> Result<Option<Vec<PackInfo>>, LogError> {
        let c = &self.config.compaction;
        let eligible = &m.packs[..m.packs.partition_point(|p| p.last_seq <= horizon)];
        let listed: std::collections::HashSet<u64> = m.packs.iter().map(|p| p.pack_id).collect();
        state.estimates.retain(|id, _| listed.contains(id));
        let committed = self.shared.committed().seq;
        let floor = job_floor(m, horizon, self.shared.derived(m));
        let mut deadest: Option<(f64, &PackInfo)> = None;
        for p in eligible
            .iter()
            .filter(|p| !state.skipped.contains_key(&p.pack_id))
        {
            let due = state
                .estimates
                .get(&p.pack_id)
                .is_none_or(|e| e.may_reach(c.dead_fraction_trigger, committed, floor));
            if due {
                // A full pool skips the estimate this run; the next one retries.
                match self.estimate(p, committed, floor)? {
                    Some(e) => state.estimates.insert(p.pack_id, e),
                    None => continue,
                };
            }
            let Some(f) = state.estimates[&p.pack_id].fraction else {
                continue;
            };
            if f >= c.dead_fraction_trigger && deadest.is_none_or(|(g, _)| f > g) {
                deadest = Some((f, p));
            }
        }
        if let Some((_, p)) = deadest {
            return Ok(Some(vec![p.clone()]));
        }
        let small = |p: &PackInfo| {
            p.bytes <= c.small_pack_max_bytes && !state.skipped.contains_key(&p.pack_id)
        };
        let want = c.small_pack_count_trigger as usize;
        let mut run_start = 0;
        for (i, p) in eligible.iter().enumerate() {
            if !small(p) {
                run_start = i + 1;
            } else if i + 1 - run_start == want {
                return Ok(Some(eligible[run_start..=i].to_vec()));
            }
        }
        Ok(None)
    }

    /// The Put at `seq` of `pk` is kept if Current, or if superseded by a Put past `floor`, so
    /// a Delete job whose cut it was live at, consumed or not yet, may still resolve it from the
    /// payloads (VG5), and a Deriver still finds a Revision search shows until the Segments
    /// cover its successor (VG2). A deleted key's Put goes: the DeleteById excludes it
    /// directly, consumed before any job resolves.
    fn fate(
        &self,
        pk: &[u8],
        origin_shard_id: u32,
        seq: u64,
        floor: u64,
    ) -> Result<Fate, LogError> {
        let this = DocKey {
            origin_shard_id,
            put_seq: seq,
        };
        Ok(match self.shared.pk.get(pk)? {
            Some(current) if current == this => Fate::Current,
            Some(current) if current.put_seq > floor => Fate::Held,
            _ => Fate::Dropped,
        })
    }

    /// Samples `compaction.dead_sample_puts` Puts from blocks spread across the Pack (all of
    /// them in a smaller Pack) and checks each's [`Fate`] at `floor`. `None` when the
    /// compaction pool cannot hold a block.
    fn estimate(
        &self,
        p: &PackInfo,
        committed_seq: u64,
        floor: u64,
    ) -> Result<Option<Estimate>, LogError> {
        let fs = &*self.shared.fs;
        let segments = &self.shared.paths.segments;
        let dir_path = pack::dir_path(segments, p.pack_id);
        let dir = pack::read_dir(&*fs.open(&dir_path)?, &dir_path)?;
        let path = pack::pack_path(segments, p.pack_id);
        let mut blocks = PackBlocks::open(fs, &path)?;
        let origin = blocks.header.origin_shard_id;
        let n = dir.entries.len();
        let want = u64::from(self.config.compaction.dead_sample_puts);
        let (mut checked, mut dead, mut held, mut read) = (0u64, 0u64, 0u64, 0usize);
        for i in spread(n) {
            if checked >= want {
                break;
            }
            let offset = dir.entries[i].offset;
            let until = dir.entries.get(i + 1).map_or(u64::MAX, |e| e.offset);
            blocks.seek(offset, until);
            let block = blocks.next_header()?.ok_or_else(|| {
                super::active::inconsistent(&path, "a .dir entry points past the blocks")
            })?;
            if block.is_oversized() {
                // An estimate reads only the lone frame's head (F11), its body unchecked: the
                // run that acts on it checks every byte.
                if !self.pool.try_hold(FRAME_HEAD_BYTES as u64) {
                    self.pool.try_hold(0);
                    return Ok(None);
                }
                let head = blocks.read_frame_head(&block)?;
                let frame = peek_frame_head(&head).ok_or_else(|| malformed(&path, offset))?;
                read += 1;
                if let (RecordKind::Put, Some(pk)) = (frame.kind, frame.pk) {
                    checked += 1;
                    match self.fate(pk, origin, frame.seq, floor)? {
                        Fate::Current => {}
                        Fate::Held => held += 1,
                        Fate::Dropped => dead += 1,
                    }
                }
                continue;
            }
            if !self.pool.try_hold(PackBlocks::read_bytes(&block)) {
                self.pool.try_hold(0);
                return Ok(None);
            }
            let raw = blocks.read(&block)?;
            read += 1;
            let mut at = 0;
            while at < raw.len() {
                let frame = peek_frame(&raw[at..]).ok_or_else(|| malformed(&path, offset))?;
                if let (RecordKind::Put, Some(pk)) = (frame.kind, frame.pk) {
                    checked += 1;
                    match self.fate(pk, origin, frame.seq, floor)? {
                        Fate::Current => {}
                        Fate::Held => held += 1,
                        Fate::Dropped => dead += 1,
                    }
                }
                at += frame.bytes.len();
            }
        }
        self.pool.try_hold(0);
        Ok(Some(Estimate {
            fraction: (checked > 0).then(|| dead as f64 / checked as f64),
            held: held as f64 / checked.max(1) as f64,
            puts: if read == 0 {
                0.0
            } else {
                checked as f64 * n as f64 / read as f64
            },
            at_seq: committed_seq,
            floor,
        }))
    }

    fn ask<T>(
        &self,
        message: impl FnOnce(mpsc::SyncSender<Result<T, LogError>>) -> Message,
    ) -> Result<T, LogError> {
        let (tx, rx) = mpsc::sync_channel(1);
        let stopped = || LogError::WriterStopped("the canonical log writer has stopped".into());
        self.writer.send(message(tx)).map_err(|_| stopped())?;
        rx.recv().map_err(|_| stopped())?
    }

    /// `count` output ids: spare ones first, else a fresh reservation from the writer.
    fn reserve(&self, state: &mut State, count: u64) -> Result<Vec<u64>, LogError> {
        if state.spare.len() as u64 >= count {
            return Ok(state.spare.drain(..count as usize).collect());
        }
        let first = self.ask(|reply| Message::Reserve { count, reply })?;
        Ok((first..first + count).collect())
    }

    fn run(
        &self,
        state: &mut State,
        pin: &Pin,
        horizon: u64,
        inputs: Vec<PackInfo>,
    ) -> Result<CompactionOutcome, LogError> {
        let m = pin.manifest();
        let floor = job_floor(m, horizon, self.shared.derived(m));
        let working = PackBuilder::working_bytes(&self.config.pack);
        // Check the fixed buffers fit before the writer seals for output ids.
        if !self.pool.try_hold(working) {
            return Ok(self.backed_off());
        }
        let bytes_in: u64 = inputs.iter().map(|p| p.bytes).sum();
        let target = self.config.log.seal_size_bytes;
        // Outputs split only past `target` bytes, so this many ids suffice unless outputs grow
        // past their inputs (another codec); the last output then absorbs the rest.
        let count = bytes_in / target + inputs.len() as u64;
        let ids = match self.reserve(state, count) {
            Ok(ids) => ids,
            Err(e) => {
                self.pool.try_hold(0);
                return Err(e);
            }
        };
        debug_assert!(
            self.shared.manifests.current().is_none_or(|c| {
                ids.iter().all(|id| *id < c.active_pack_id)
                    && c.packs.iter().all(|p| !ids.contains(&p.pack_id))
            }),
            "compaction output ids must be fresh: the read caches key Packs by id (P6)"
        );
        let staged = self.shared.manifests.stage(&ids);
        let oldest = m.packs.first().map(|p| p.pack_id) == inputs.first().map(|p| p.pack_id);
        let result = self.write_outputs(&inputs, &ids, oldest, floor, working);
        self.pool.try_hold(0);
        let (outputs, unused, mut report) = match result {
            Ok(done) => done,
            // Files may exist under these ids: they are not reused.
            Err(Stop::Failed(e)) => return Err(e),
            Err(Stop::BackOff) => {
                self.remove_staged(&ids)?;
                state.spare.extend(ids);
                return Ok(self.backed_off());
            }
            Err(Stop::Closing) => {
                self.remove_staged(&ids)?;
                return Ok(CompactionOutcome::BackedOff);
            }
        };
        state.spare.extend(unused);
        let fs = &*self.shared.fs;
        let segments = &self.shared.paths.segments;
        for b in &outputs {
            pack::install(fs, segments, b.info.pack_id, "dir")?;
            fs.crash_point("compaction.dir_renamed")?;
        }
        // Open refuses a Pack without its .dir, and the outputs sit below the active log's id,
        // where open lists them: every .dir is durable before any Pack appears.
        fs.sync_dir(segments)?;
        fs.crash_point("compaction.dirs_synced")?;
        for b in &outputs {
            pack::install(fs, segments, b.info.pack_id, "pack")?;
            fs.crash_point("compaction.pack_renamed")?;
        }
        fs.sync_dir(segments)?;
        fs.crash_point("compaction.segments_synced")?;
        // Any thread may publish: the view only moves forward, so this never races a seal.
        self.shared.publish(ManifestDelta {
            remove_packs: report.inputs.clone(),
            add_packs: outputs.iter().map(|b| b.info.clone()).collect(),
            ..Default::default()
        })?;
        // After the view swap: no get can resolve to an input again (it reads under the view
        // guard, which the swap's write lock waited out), so the eviction is final (CC8).
        (self.shared.engine.caches).evict_packs(self.shared.cache_tag, &report.inputs);
        drop(staged);
        report.outputs = outputs.into_iter().map(|b| b.info).collect();
        report.bytes_out = report.outputs.iter().map(|p| p.bytes).sum();
        report.bytes_in = bytes_in;
        self.metrics.runs.increment(1);
        self.metrics.bytes_in.increment(report.bytes_in);
        self.metrics.bytes_out.increment(report.bytes_out);
        if report.puts_in > 0 {
            self.metrics
                .dead_ratio
                .set(report.dead_puts as f64 / report.puts_in as f64);
        }
        // Not fatal, like every GC: the inputs go on a later run once unpinned.
        if let Err(error) = self.shared.gc() {
            tracing::warn!(%error, "manifest GC after compaction failed");
        }
        tracing::info!(
            inputs = ?report.inputs,
            outputs = report.outputs.len(),
            bytes_in = report.bytes_in,
            bytes_out = report.bytes_out,
            dead_puts = report.dead_puts,
            "compacted Packs"
        );
        Ok(CompactionOutcome::Compacted(report))
    }

    /// Compacts the Projection chunk with the largest dead fraction at or above
    /// `compaction.dead_fraction_trigger`, if any (CC9): dead rows are those of Revisions the
    /// pinned visibility generation excludes, as merges drop them from Rowsets. A chunk's rows
    /// are counted from its files' presence bitmaps, then bounded by that count and the
    /// exclusions added since, and counted again once the bound reaches the trigger.
    pub fn compact_projections(&self) -> Result<CompactionOutcome, DerivedError> {
        let mut state = self.lock_run();
        let pin = self.pin();
        let m = pin.manifest();
        let Some(last) = m.projections.last() else {
            return Ok(CompactionOutcome::Idle);
        };
        if state.chunks_idle_at == Some(m.manifest_id) {
            return Ok(CompactionOutcome::Idle);
        }
        let v = &m.visibility;
        // What a merge drops: a deferred exclusion counts once the Segments cover its killer.
        // shortcut: the set is held unreserved, as a merge's is; reserve it if exclusions
        // outgrow the compaction pool.
        let excluded = super::view::Exclusions::new(m, &[&v.direct, &v.jobs], &v.deferred).within(
            &self.shared,
            1,
            last.last_seq,
        )?;
        let trigger = self.config.compaction.dead_fraction_trigger;
        let listed: std::collections::HashSet<_> = m.projections.iter().map(chunk_key).collect();
        state.chunks.retain(|k, _| listed.contains(k));
        state.chunk_lens.retain(|k, _| listed.contains(k));
        let files = DerivedFiles::of(&self.shared);
        let mut deadest: Option<(f64, &ProjectionChunk)> = None;
        for c in m.projections.iter().filter(|c| !c.fields.is_empty()) {
            let n = excluded.rank(c.last_seq) - excluded.rank(c.first_put_seq.saturating_sub(1));
            let count = match state.chunks.get(&chunk_key(c)) {
                // Exclusions only grow: those since the count bound the rows dead since.
                Some(e)
                    if ((e.dead + n.saturating_sub(e.excluded)) as f64)
                        < trigger * e.rows as f64 =>
                {
                    continue
                }
                _ => {
                    let e = count_rows(&files, c, &excluded, n)?;
                    *state.chunks.entry(chunk_key(c)).insert_entry(e).get()
                }
            };
            let f = count.dead as f64 / count.rows.max(1) as f64;
            if count.dead > 0 && f >= trigger && deadest.is_none_or(|(g, _)| f > g) {
                deadest = Some((f, c));
            }
        }
        let run = match deadest {
            Some((_, chunk)) => vec![chunk.clone()],
            None if !self.config.compaction.merge_projection_chunks => {
                state.chunks_idle_at = Some(m.manifest_id);
                return Ok(CompactionOutcome::Idle);
            }
            None => match self.mergeable(&mut state, m, &files)? {
                Some(run) => run.to_vec(),
                None => {
                    state.chunks_idle_at = Some(m.manifest_id);
                    return Ok(CompactionOutcome::Idle);
                }
            },
        };
        let outcome = self.compact_chunks(&mut state, m, run, &excluded);
        self.pool.try_hold(0);
        outcome
    }

    /// The first run of two or more seq-adjacent chunks inside one Segment whose files of each
    /// field add up to at most `projection.chunk_bytes` (ds2.37). Never across Segments: a
    /// Segment finds its chunks by containment, and a repair rolls back to a Segment's start.
    /// Capped at half the compaction pool, as a merge reserves twice its inputs.
    fn mergeable<'m>(
        &self,
        state: &mut State,
        m: &'m Manifest,
        files: &DerivedFiles,
    ) -> Result<Option<&'m [ProjectionChunk]>, DerivedError> {
        let target =
            (self.config.projection.chunk_bytes).min(self.config.memory.compaction_bytes / 2);
        let chunks = &m.projections;
        for s in &m.segments {
            let lo = chunks.partition_point(|c| c.first_seq < s.first_seq);
            let hi = chunks.partition_point(|c| c.last_seq <= s.last_seq).max(lo);
            let (mut start, mut sums) = (lo, HashMap::<u16, u64>::new());
            for i in lo..hi {
                let c = &chunks[i];
                let lens = match state.chunk_lens.entry(chunk_key(c)) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(e) => e.insert(
                        (c.files())
                            .map(|f| Ok(files.fs.open(&files.root.join(f))?.len()))
                            .collect::<Result<_, DerivedError>>()?,
                    ),
                };
                let fits = (c.fields.iter().zip(lens.iter()))
                    .all(|(f, len)| sums.get(f).unwrap_or(&0) + len <= target);
                if !fits {
                    if i - start >= 2 {
                        return Ok(Some(&chunks[start..i]));
                    }
                    (start, sums) = (i, HashMap::new());
                }
                for (f, len) in c.fields.iter().zip(lens.iter()) {
                    *sums.entry(*f).or_default() += len;
                }
            }
            if hi - start >= 2 {
                return Ok(Some(&chunks[start..hi]));
            }
        }
        Ok(None)
    }

    /// Writes the live rows of the seq-adjacent `chunks`, field by field, as one chunk over
    /// their Seqs under a fresh generation, and publishes the swap. Reserves twice the field's
    /// input files first (J1's working set: the output so far with one input read and decoded,
    /// then the output and its encoding) and backs off when it does not fit.
    fn compact_chunks(
        &self,
        state: &mut State,
        m: &Manifest,
        chunks: Vec<ProjectionChunk>,
        excluded: &RoaringTreemap,
    ) -> Result<CompactionOutcome, DerivedError> {
        let started = std::time::Instant::now();
        let shared = &self.shared;
        let files = DerivedFiles::of(shared);
        let (mut bytes_before, mut bytes_after, mut rows, mut dead) = (0, 0, 0, 0);
        let mut added = ProjectionChunk {
            last_seq: chunks.last().expect("at least one chunk").last_seq,
            fields: Vec::new(),
            generation: COMPACTED_GENERATION | m.manifest_id,
            ..chunks[0].clone()
        };
        let mut staging = Staging::new(
            Arc::clone(&shared.fs),
            files.root.clone(),
            Arc::clone(&shared.manifests),
        );
        let fields: std::collections::BTreeSet<u16> = chunks
            .iter()
            .flat_map(|c| c.fields.iter().copied())
            .collect();
        for f in fields {
            let inputs: Vec<&ProjectionChunk> =
                chunks.iter().filter(|c| c.fields.contains(&f)).collect();
            let mut len = 0;
            for c in &inputs {
                len += shared.fs.open(&files.root.join(c.field_path(f)))?.len();
            }
            bytes_before += len;
            if !self.pool.try_hold(2 * len) {
                return Ok(self.backed_off());
            }
            let mut live: Option<FieldProjection> = None;
            for c in inputs {
                let old = files.field(c, f)?.expect("a listed field has its file");
                let live = live.get_or_insert_with(|| {
                    let header = FileHeader {
                        first_seq: added.first_seq,
                        ..old.header
                    };
                    FieldProjection::new(header, f, added.first_put_seq)
                });
                for (s, row) in old.iter() {
                    rows += 1;
                    if excluded.contains(s) {
                        dead += 1;
                        continue;
                    }
                    match row.to_cbor()? {
                        Some(v) => live.push(s, &v)?,
                        None => live.push_invalid(s)?,
                    }
                }
            }
            let Some(mut live) = live.filter(|p| p.rows() > 0) else {
                continue;
            };
            live.last_seq = added.last_seq;
            live.granule = self.config.projection.read_granule_bytes;
            let encoded = live.encode()?;
            drop(live);
            bytes_after += encoded.len() as u64;
            staging.write_all(&added.field_path(f), &encoded)?;
            added.fields.push(f);
        }
        shared.fs.crash_point("projection.compacted_synced")?;
        staging.commit()?;
        shared.publish(ManifestDelta {
            remove_projections: chunks.clone(),
            add_projections: vec![added.clone()],
            ..Default::default()
        })?;
        drop(staging);
        let n =
            excluded.rank(added.last_seq) - excluded.rank(added.first_put_seq.saturating_sub(1));
        let left = ChunkCount {
            rows: rows - dead,
            dead: 0,
            excluded: n,
        };
        state.chunks.insert(chunk_key(&added), left);
        // Not fatal, like every GC: the old files go on a later run once unpinned.
        if let Err(error) = shared.gc() {
            tracing::warn!(%error, "manifest GC after compacting Projection chunks failed");
        }
        tracing::info!(
            first_seq = added.first_seq,
            last_seq = added.last_seq,
            chunks = chunks.len(),
            rows,
            dead_rows = dead,
            fields_left = added.fields.len(),
            bytes_before,
            bytes_after,
            seconds = started.elapsed().as_secs_f64(),
            "compacted a Projection chunk"
        );
        Ok(CompactionOutcome::ProjectionCompacted {
            removed: chunks,
            added,
            rows,
            dead_rows: dead,
        })
    }

    fn backed_off(&self) -> CompactionOutcome {
        self.pool.try_hold(0);
        self.metrics.backoffs.increment(1);
        tracing::info!("compaction backed off: the compaction pool is full");
        CompactionOutcome::BackedOff
    }

    /// Removes the staged files of an abandoned run. Never committed: open would remove them too.
    fn remove_staged(&self, ids: &[u64]) -> Result<(), LogError> {
        let fs = &*self.shared.fs;
        let segments = &self.shared.paths.segments;
        for name in fs.list(segments)? {
            if let Some((id, _, true)) = pack::parse_name(&name) {
                if ids.contains(&id) {
                    fs.remove(&segments.join(name))?;
                }
            }
        }
        Ok(())
    }

    /// Streams the inputs into staged outputs named by `ids`, reserving each block's buffers in
    /// the compaction pool before reading it. Returns the outputs and the ids left unused.
    #[allow(clippy::type_complexity)]
    fn write_outputs(
        &self,
        inputs: &[PackInfo],
        ids: &[u64],
        oldest: bool,
        floor: u64,
        working: u64,
    ) -> Result<(Vec<pack::Built>, Vec<u64>, CompactionReport), Stop> {
        let shared = &*self.shared;
        let fs = &*shared.fs;
        let segments = &shared.paths.segments;
        let config = &self.config.pack;
        let piece = config.block_target_max_bytes;
        let target = self.config.log.seal_size_bytes;
        let now = shared.clock.now_ms();
        // `Some` on a Shard with a Replication group: its durable Replication checkpoint.
        let replicated = shared.applied().map(|_| shared.durable_checkpoint());
        let mut report = CompactionReport {
            inputs: inputs.iter().map(|p| p.pack_id).collect(),
            outputs: Vec::new(),
            bytes_in: 0,
            bytes_out: 0,
            puts_in: 0,
            dead_puts: 0,
            records_in: 0,
            records_out: 0,
        };
        let template = PackBlocks::open(fs, &pack::pack_path(segments, inputs[0].pack_id))?.header;
        let origin = template.origin_shard_id;
        let mut ids = ids.iter().copied();
        let first = FileHeader {
            pack_id: ids.next().expect("at least one id"),
            first_seq: inputs[0].first_seq,
            ..template
        };
        let mut out = Outputs {
            builder: PackBuilder::create(fs, segments, &first, config)?,
            fs,
            segments,
            config,
            template,
            ids,
            done: Vec::new(),
            split_due: false,
        };
        // The open Batch's BatchStart, written only once something of the Batch is kept.
        let mut start: Option<(u64, Vec<u8>)> = None;
        let mut batch_kept = false;
        for input in inputs {
            let path = pack::pack_path(segments, input.pack_id);
            let mut blocks = PackBlocks::open(fs, &path)?;
            let mut records = 0u64;
            while let Some(block) = blocks.next_header()? {
                if self.closing.load(Ordering::Relaxed) {
                    return Err(Stop::Closing);
                }
                if block.is_oversized() {
                    // One frame (F11), never held: copied, or only checked, a piece at a time.
                    if !self.pool.try_hold(working + piece) {
                        return Err(Stop::BackOff);
                    }
                    let head = blocks.read_frame_head(&block)?;
                    let frame = peek_frame_head(&head).ok_or_else(|| malformed(&path, 0))?;
                    records += 1;
                    // Decided on the head before its CRC is checked: a damaged frame fails
                    // `stream` either way, so the run publishes nothing.
                    let kind = match frame.kind {
                        RecordKind::Put => {
                            report.puts_in += 1;
                            let pk = frame.pk.ok_or_else(|| malformed(&path, 0))?;
                            let fate = self.fate(pk, origin, frame.seq, floor)?;
                            let dropped = matches!(fate, Fate::Dropped);
                            report.dead_puts += u64::from(dropped);
                            (!dropped).then_some(FrameKind::Put)
                        }
                        RecordKind::DeleteById if oldest => None,
                        RecordKind::BatchStart | RecordKind::BatchCommit => {
                            return Err(malformed(&path, 0).into())
                        }
                        _ => Some(FrameKind::Other),
                    };
                    match kind {
                        Some(kind) => {
                            out.keep(&mut start, frame.seq)?.add_streamed(
                                &mut blocks,
                                &block,
                                &head,
                                frame.seq,
                                kind,
                            )?;
                            batch_kept = true;
                        }
                        None => blocks.stream(&block, &head, piece as usize, |_| Ok(()))?,
                    }
                    continue;
                }
                if !self.pool.try_hold(working + PackBlocks::read_bytes(&block)) {
                    return Err(Stop::BackOff);
                }
                let raw = blocks.read(&block)?;
                let mut at = 0;
                while at < raw.len() {
                    let frame =
                        peek_frame(&raw[at..]).ok_or_else(|| malformed(&path, at as u64))?;
                    records += 1;
                    match frame.kind {
                        RecordKind::BatchStart => {
                            start = Some((frame.seq, frame.bytes.to_vec()));
                            batch_kept = false;
                        }
                        RecordKind::Put => {
                            report.puts_in += 1;
                            let pk = frame.pk.ok_or_else(|| malformed(&path, at as u64))?;
                            if !matches!(self.fate(pk, origin, frame.seq, floor)?, Fate::Dropped) {
                                out.keep(&mut start, frame.seq)?.add(
                                    frame.bytes,
                                    frame.seq,
                                    FrameKind::Put,
                                )?;
                                batch_kept = true;
                            } else {
                                report.dead_puts += 1;
                            }
                        }
                        // ADR-0005: no older Put of the key can survive outside this merge.
                        RecordKind::DeleteById if oldest => {}
                        RecordKind::BatchCommit => {
                            let (record, _) = LogRecord::decode(frame.bytes)
                                .map_err(|_| malformed(&path, at as u64))?;
                            let RecordBody::BatchCommit(commit) = record.body else {
                                return Err(malformed(&path, at as u64).into());
                            };
                            let committed_at_ms = commit.committed_at_ms;
                            // On a Shard with a Replication group, only a Batch the durable
                            // Replication checkpoint covers, expired at its logical time: a reopen
                            // needs every Batch after it, and this Node's clock decides nothing
                            // (RS4). shortcut: under the Replication checkpoint's one retention
                            // period, see `Shared::durable_expiry` (thoth-ng-5eyq.7).
                            let expired = match &replicated {
                                None => shared.ops.expired(committed_at_ms, now),
                                Some(c) => {
                                    let r = c.as_ref().and_then(|c| c.op_id_retention_ms);
                                    let c = c.as_ref().filter(|c| frame.seq <= c.seq);
                                    c.zip(r).is_some_and(|(c, r)| {
                                        super::ops::expired(committed_at_ms, c.logical_time_ms, r)
                                    })
                                }
                            };
                            if batch_kept || !expired {
                                let kind = FrameKind::Commit { committed_at_ms };
                                out.keep(&mut start, frame.seq)?.add(
                                    frame.bytes,
                                    frame.seq,
                                    kind,
                                )?;
                            }
                            start = None;
                            out.batch_end(target);
                        }
                        _ => {
                            let kind = FrameKind::Other;
                            out.keep(&mut start, frame.seq)?
                                .add(frame.bytes, frame.seq, kind)?;
                            batch_kept = true;
                        }
                    }
                    at += frame.bytes.len();
                }
            }
            if records != blocks.footer.record_count {
                return Err(Stop::Failed(super::active::inconsistent(
                    &path,
                    "record count disagrees with the footer",
                )));
            }
        }
        let (outputs, unused) = out.finish(inputs.last().expect("non-empty").last_seq)?;
        report.records_in = inputs.iter().map(|p| p.record_count).sum();
        report.records_out = outputs.iter().map(|b| b.info.record_count).sum();
        Ok((outputs, unused, report))
    }
}

fn malformed(path: &std::path::Path, offset: u64) -> LogError {
    LogError::Corrupt {
        path: path.to_owned(),
        offset,
        error: FormatError::Malformed("invalid frame inside a verified block"),
    }
}

/// The background worker: runs [`Compactor::compact`], then
/// [`Compactor::compact_projections`] until none is due, every `interval` until `stop` closes.
/// A failed run is logged and retried next time; a stopped writer, which no run can get past,
/// or a panic ends the worker, logged once.
pub(crate) fn background(
    compactor: &Compactor,
    stop: &mpsc::Receiver<()>,
    interval: std::time::Duration,
) {
    while let Err(mpsc::RecvTimeoutError::Timeout) = stop.recv_timeout(interval) {
        let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let packs = compactor.compact();
            // Every sealed range adds chunks: one per interval fell behind (ds2.37).
            loop {
                match compactor.compact_projections() {
                    Ok(CompactionOutcome::ProjectionCompacted { .. })
                        if matches!(stop.try_recv(), Err(mpsc::TryRecvError::Empty)) => {}
                    Ok(_) => break,
                    Err(error) => {
                        tracing::warn!(%error, "Projection chunk compaction failed");
                        break;
                    }
                }
            }
            packs
        }));
        match run {
            Ok(Ok(_)) => {}
            Ok(Err(error @ LogError::WriterStopped(_))) => {
                tracing::error!(%error, "canonical compaction stopped: the writer has stopped");
                return;
            }
            // Not fatal: a failed run leaves its inputs published; the next retries.
            Ok(Err(error)) => tracing::warn!(%error, "canonical compaction failed"),
            Err(_) => {
                tracing::error!("canonical compaction panicked; the background worker stops");
                return;
            }
        }
    }
}
