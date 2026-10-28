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
//! - a Put the PK directory names as current; a superseded or deleted Put is dropped;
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
use super::pack::{self, FrameKind, PackBlocks, PackBuilder};
use super::writer::Message;
use super::{LogError, PackInfo, Shared};
use crate::config::EngineConfig;
use crate::manifest::{Manifest, ManifestDelta, PackStats, Pin};
use metrics::{Counter, Gauge};
use std::collections::BTreeMap;
use std::sync::{mpsc, Arc, Mutex, MutexGuard};
use thoth_format::limits::FRAME_HEADER_BYTES;
use thoth_format::{DocKey, FileHeader, FormatError, LogRecord, RecordBody};

/// What one call to [`super::Shard::compact`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactionOutcome {
    /// No trigger fired on Packs at or below `pk_directory_seq`.
    Idle,
    /// The compaction pool could not hold the next block's buffers: nothing was published, and
    /// the next run tries again.
    BackedOff,
    Compacted(CompactionReport),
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
pub(crate) struct PoolHold {
    pool: Arc<CompactionPool>,
    mine: Mutex<u64>,
}

impl PoolHold {
    pub fn new(pool: &Arc<CompactionPool>) -> Self {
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
    pub fn set_seal(&self, bytes: u64) {
        self.set(bytes, true);
    }

    /// A compaction's reservation: refused when it does not fit.
    pub fn try_hold(&self, bytes: u64) -> bool {
        self.set(bytes, false)
    }
}

impl Drop for PoolHold {
    fn drop(&mut self) {
        self.set(0, true);
    }
}

/// Per-Pack statistics kept by the writer: Dead revisions are counted as they die, at commit.
#[derive(Debug, Default)]
pub(crate) struct Stats {
    pub packs: BTreeMap<u64, PackStats>,
    /// Dead revisions still in the active log: they move to its Pack at the seal.
    pub active_dead: u64,
}

impl Stats {
    /// Counts the Puts at `put_seqs` as dead, attributing each to its Pack in `manifest` or to
    /// the active log.
    pub fn note_dead(&mut self, manifest: &Manifest, put_seqs: &[u64]) {
        for &seq in put_seqs {
            if seq > manifest.canonical_checkpoint() {
                self.active_dead += 1;
            } else if let Some(p) = manifest.pack_for(seq) {
                self.packs.entry(p.pack_id).or_default().dead_puts += 1;
            }
        }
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
    /// One run at a time, manual or background.
    running: Mutex<()>,
}

/// Why a run stopped early.
enum Stop {
    BackOff,
    Failed(LogError),
}

impl<E: Into<LogError>> From<E> for Stop {
    fn from(e: E) -> Self {
        Stop::Failed(e.into())
    }
}

/// Frame tags (INVARIANTS F6) that compaction reads without decoding the whole frame.
const PUT: u8 = 2;
const DELETE_BY_ID: u8 = 3;
const BATCH_START: u8 = 1;
const BATCH_COMMIT: u8 = 7;

/// One frame inside a CRC-verified block: `len u32 | len_crc u32 | crc u32 | tag u8 | seq u64 |
/// body`, with `len` counting `tag..body`.
struct Frame<'a> {
    bytes: &'a [u8],
    tag: u8,
    seq: u64,
    body: &'a [u8],
}

fn next_frame(block: &[u8]) -> Option<Frame<'_>> {
    let len = u32::from_le_bytes(block.get(..4)?.try_into().ok()?) as usize;
    let bytes = block.get(..FRAME_HEADER_BYTES + len)?;
    let rest = bytes.get(FRAME_HEADER_BYTES..)?;
    Some(Frame {
        bytes,
        tag: *rest.first()?,
        seq: u64::from_le_bytes(rest.get(1..9)?.try_into().ok()?),
        body: rest.get(9..)?,
    })
}

/// The Primary key at the start of a Put or DeleteById body: `pk_len u16 | pk`.
fn frame_pk(body: &[u8]) -> Option<&[u8]> {
    let len = u16::from_le_bytes(body.get(..2)?.try_into().ok()?) as usize;
    body.get(2..2 + len)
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
            running: Mutex::new(()),
        }
    }

    fn lock_run(&self) -> MutexGuard<'_, ()> {
        self.running.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn pin(&self) -> Pin {
        self.shared
            .manifests
            .pin()
            .expect("an open Shard always has a committed manifest")
    }

    /// Compacts what a trigger selects, if anything.
    pub fn compact(&self) -> Result<CompactionOutcome, LogError> {
        let _one = self.lock_run();
        let pin = self.pin();
        let horizon = self.shared.pk.durable_seq();
        let stats = self.shared.stats().packs.clone();
        match select(pin.manifest(), horizon, &stats, &self.config) {
            Some(inputs) => self.run(&pin, inputs),
            None => Ok(CompactionOutcome::Idle),
        }
    }

    /// Compacts exactly `pack_ids`: listed, seq-adjacent, and all at or below
    /// `pk_directory_seq`, or the run is refused.
    pub fn compact_packs(&self, pack_ids: &[u64]) -> Result<CompactionOutcome, LogError> {
        let _one = self.lock_run();
        let pin = self.pin();
        let m = pin.manifest();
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
        let horizon = self.shared.pk.durable_seq();
        let last = inputs.last().expect("non-empty").last_seq;
        if last > horizon {
            return refuse(format!(
                "inputs reach Seq {last}, past pk_directory_seq {horizon}"
            ));
        }
        self.run(&pin, inputs)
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

    fn run(&self, pin: &Pin, inputs: Vec<PackInfo>) -> Result<CompactionOutcome, LogError> {
        let m = pin.manifest();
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
        let first_id = match self.ask(|reply| Message::Reserve { count, reply }) {
            Ok(id) => id,
            Err(e) => {
                self.pool.try_hold(0);
                return Err(e);
            }
        };
        let ids: Vec<u64> = (first_id..first_id + count).collect();
        let staged = self.shared.manifests.stage(&ids);
        let oldest = m.packs.first().map(|p| p.pack_id) == inputs.first().map(|p| p.pack_id);
        let result = self.write_outputs(&inputs, &ids, oldest, working);
        self.pool.try_hold(0);
        let (outputs, mut report) = match result {
            Ok(done) => done,
            Err(Stop::Failed(e)) => return Err(e),
            Err(Stop::BackOff) => {
                self.remove_staged(&ids)?;
                return Ok(self.backed_off());
            }
        };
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
        let stats: BTreeMap<u64, PackStats> = outputs
            .iter()
            .map(|b| {
                let s = PackStats {
                    puts: b.puts,
                    dead_puts: 0,
                };
                (b.info.pack_id, s)
            })
            .collect();
        // Any thread may publish: the view only moves forward, so this never races a seal.
        self.shared.publish(ManifestDelta {
            remove_packs: report.inputs.clone(),
            add_packs: outputs.iter().map(|b| b.info.clone()).collect(),
            pack_stats: Some(stats.clone()),
            ..Default::default()
        })?;
        {
            // Deaths the writer attributed to an input meanwhile are lost: the counts are
            // estimates (CC1).
            let mut s = self.shared.stats();
            for id in &report.inputs {
                s.packs.remove(id);
            }
            s.packs.extend(stats);
        }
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
        if let Err(error) = self.shared.manifests.gc() {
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
    /// the compaction pool before reading it.
    fn write_outputs(
        &self,
        inputs: &[PackInfo],
        ids: &[u64],
        oldest: bool,
        working: u64,
    ) -> Result<(Vec<pack::Built>, CompactionReport), Stop> {
        let shared = &*self.shared;
        let fs = &*shared.fs;
        let segments = &shared.paths.segments;
        let config = &self.config.pack;
        let target = self.config.log.seal_size_bytes;
        let now = shared.clock.now_ms();
        let points = ["compaction.pack_synced", "compaction.dir_synced"];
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
        let mut ids = ids.iter().copied();
        let mut outputs = Vec::new();
        let h = PackBlocks::open(fs, &pack::pack_path(segments, inputs[0].pack_id))?.header;
        let header = |pack_id, first_seq| FileHeader {
            pack_id,
            first_seq,
            ..h
        };
        let first = header(ids.next().expect("ids"), inputs[0].first_seq);
        let mut builder = PackBuilder::create(fs, segments, &first, config, None)?;
        // The open Batch's BatchStart, written only once something of the Batch is kept.
        let mut start: Option<(u64, Vec<u8>)> = None;
        let mut batch_kept = false;
        for input in inputs {
            let path = pack::pack_path(segments, input.pack_id);
            let mut blocks = PackBlocks::open(fs, &path)?;
            let mut records = 0u64;
            while let Some(block) = blocks.next_header()? {
                if !self.pool.try_hold(working + PackBlocks::read_bytes(&block)) {
                    return Err(Stop::BackOff);
                }
                let raw = blocks.read(&block)?;
                let mut at = 0;
                while at < raw.len() {
                    let malformed = || LogError::Corrupt {
                        path: path.clone(),
                        offset: at as u64,
                        error: FormatError::Malformed("invalid frame inside a verified block"),
                    };
                    let frame = next_frame(&raw[at..]).ok_or_else(malformed)?;
                    records += 1;
                    match frame.tag {
                        BATCH_START => {
                            start = Some((frame.seq, frame.bytes.to_vec()));
                            batch_kept = false;
                        }
                        PUT => {
                            report.puts_in += 1;
                            let pk = frame_pk(frame.body).ok_or_else(malformed)?;
                            let current = DocKey {
                                origin_shard_id: h.origin_shard_id,
                                put_seq: frame.seq,
                            };
                            if shared.pk.get(pk)? == Some(current) {
                                keep(&mut builder, &mut start, &frame, FrameKind::Put)?;
                                batch_kept = true;
                            } else {
                                report.dead_puts += 1;
                            }
                        }
                        // ADR-0005: no older Put of the key can survive outside this merge.
                        DELETE_BY_ID if oldest => {}
                        BATCH_COMMIT => {
                            let (record, _) =
                                LogRecord::decode(frame.bytes).map_err(|_| malformed())?;
                            let RecordBody::BatchCommit(commit) = record.body else {
                                return Err(malformed().into());
                            };
                            let committed_at_ms = commit.committed_at_ms;
                            if batch_kept || !shared.ops.expired(committed_at_ms, now) {
                                let kind = FrameKind::Commit { committed_at_ms };
                                keep(&mut builder, &mut start, &frame, kind)?;
                            }
                            start = None;
                            if builder.len() >= target && ids.len() > 0 {
                                let next = header(ids.next().expect("checked"), frame.seq + 1);
                                let next = PackBuilder::create(fs, segments, &next, config, None)?;
                                let full = std::mem::replace(&mut builder, next);
                                outputs.push(full.finish(fs, frame.seq, points)?);
                            }
                        }
                        _ => {
                            keep(&mut builder, &mut start, &frame, FrameKind::Other)?;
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
        let last = inputs.last().expect("non-empty").last_seq;
        outputs.push(builder.finish(fs, last, points)?);
        report.records_in = inputs.iter().map(|p| p.record_count).sum();
        report.records_out = outputs.iter().map(|b| b.info.record_count).sum();
        Ok((outputs, report))
    }
}

/// Adds a kept frame, after the BatchStart its Batch still owes the output.
fn keep(
    builder: &mut PackBuilder<'_>,
    start: &mut Option<(u64, Vec<u8>)>,
    frame: &Frame<'_>,
    kind: FrameKind,
) -> Result<(), LogError> {
    if let Some((seq, bytes)) = start.take() {
        builder.add(&bytes, seq, FrameKind::Other)?;
    }
    builder.add(frame.bytes, frame.seq, kind)
}

/// The inputs a trigger selects among Packs at or below `horizon`: the Pack with the largest
/// dead fraction at or above `compaction.dead_fraction_trigger`, else the first run of at least
/// `compaction.small_pack_count_trigger` seq-adjacent Packs of at most
/// `compaction.small_pack_max_bytes`.
fn select(
    m: &Manifest,
    horizon: u64,
    stats: &BTreeMap<u64, PackStats>,
    config: &EngineConfig,
) -> Option<Vec<PackInfo>> {
    let c = &config.compaction;
    let eligible = &m.packs[..m.packs.partition_point(|p| p.last_seq <= horizon)];
    let fraction = |p: &PackInfo| {
        let s = stats.get(&p.pack_id).copied().unwrap_or_default();
        (s.puts > 0).then(|| s.dead_puts as f64 / s.puts as f64)
    };
    let deadest = eligible
        .iter()
        .filter_map(|p| Some((fraction(p)?, p)))
        .filter(|(f, _)| *f >= c.dead_fraction_trigger)
        .max_by(|a, b| a.0.total_cmp(&b.0));
    if let Some((_, p)) = deadest {
        return Some(vec![p.clone()]);
    }
    let small = |p: &PackInfo| p.bytes <= c.small_pack_max_bytes;
    let mut run_start = 0;
    for (i, p) in eligible.iter().enumerate() {
        if !small(p) {
            run_start = i + 1;
        } else if i + 1 - run_start >= c.small_pack_count_trigger as usize
            && eligible.get(i + 1).is_none_or(|q| !small(q))
        {
            return Some(eligible[run_start..=i].to_vec());
        }
    }
    None
}
