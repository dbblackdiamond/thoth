//! The text and filter definitions' [`SegmentIndexBuilder`]s, within each build's
//! `memory_bytes`. A build collects entries in memory and, once they reach half its memory,
//! appends them sorted by key as a run to its one spill file (`.tmp`, which GC and the next
//! Deriver's cleanup know). Finishing merges the runs and what is left in memory by key and
//! streams the index file; lexicon pages that outgrow a read piece wait in the spill file
//! too. Runs too many for one pass's read pieces are first merged a group at a time into
//! larger runs, appended to the same file, until one pass can read them all. Ordinals arrive
//! in order, so a key's entries in run 1, run 2, ..., then memory are already in ordinal
//! order. A Segment merge merges its inputs' index files the same way, by key, their
//! ordinals remapped, without a Put or a spilled run ([`MergeInput`]).
use super::exec::Bm25;
use super::read::{root, Expected};
use super::{
    equality_key, field_values, filter_value, Analyzer, FilterValue, IndexDefinition, IndexKind,
    SearchError,
};
use crate::config::TextIndexConfig;
use crate::cores::Cores;
use crate::derived::{
    BuildInput, CoresTaken, DerivedFiles, IndexBuildError, IndexFile, IndexOutput, MergeInput,
    Remap, SegmentBuild, SegmentIndexBuild, SegmentIndexBuilder,
};
use crate::fs::{FsError, FsFile};
use crate::manifest::{SegmentIndex, INDEXES_DIR};
use ciborium::Value;
use metrics::{Counter, Gauge};
use roaring::RoaringBitmap;
use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::btree_map::Entry;
use std::collections::hash_map::Entry as HashEntry;
use std::collections::{BTreeMap, BinaryHeap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use thoth_format::{
    block_postings, decode_bitmap, decode_numeric_block, decode_postings_block, decode_tiers,
    encode_bitmap, put_varint, tail_len, tail_read_len, DocKey, FileHeader, FileKind, FormatError,
    IndexFooter, Lexicon, Number, NumericDirectory, NumericIndexWriter, PayloadInfo, Posting,
    PostingsWriter, Put, TermEntry, TermIndexWriter,
};

/// File names under the definition's prefix.
pub(crate) const TEXT_FILE: &str = "bm25";
pub(crate) const EQUALITY_FILE: &str = "eq";
pub(crate) const NUMERIC_FILE: &str = "num";

/// Heap a new key costs beyond its bytes: its map node and entry vector or bitmap.
const KEY_OVERHEAD: u64 = 96;
/// Heap a new term costs beyond its bytes: its hash-table slot (57 B) at its sparsest, 2.3 per
/// term after a growth, and its 16 B place in the order a spill or finish sorts.
const TERM_OVERHEAD: u64 = 148;
/// Bytes of a text posting's three varints at most.
const POSTING_MAX: usize = 15;
/// A text build analyses its Puts in batches of this fraction of its memory.
const PENDING_SHARE: u64 = 32;
/// Puts a thread analyses at a time.
const CHUNK_DOCS: usize = 16;
/// Free indexing cores a text build's batch analyses on beside its own thread.
const ANALYSIS_WORKERS: usize = 3;
/// Smallest read piece, however many runs share the build's memory.
const MIN_PIECE: usize = 64;
/// A term's impact tiers (ADR-0014) as top fractions of its sample: tier 0 holds the postings
/// at least as impactful as the sample's top 1/32, tier 1 those down to its top 1/4, tier 2
/// the rest.
const TIER_TOPS: [f64; 2] = [1.0 / 32.0, 1.0 / 4.0];
/// Postings blocks' worth of a term its tiers are cut from; a term no longer is one tier.
const TIER_SAMPLE_BLOCKS: usize = 8;

pub(crate) fn builder(
    id: u64,
    def: &IndexDefinition,
    analyzer: Option<Arc<Analyzer>>,
    header: FileHeader,
    config: &TextIndexConfig,
    files: &DerivedFiles,
    metrics: &Arc<BuildMetrics>,
) -> Arc<dyn SegmentIndexBuilder> {
    let common = Common {
        id,
        field_id: def.field_id,
        header,
        config: config.clone(),
        files: files.clone(),
        metrics: Arc::clone(metrics),
        cores: files.shared.upgrade().map(|s| s.engine.indexing.clone()),
    };
    match (&def.kind, analyzer) {
        (IndexKind::Text(_), Some(analyzer)) => Arc::new(TextBuilder { common, analyzer }),
        _ => Arc::new(FilterBuilder(common)),
    }
}

#[derive(Clone)]
struct Common {
    id: u64,
    field_id: u16,
    header: FileHeader,
    config: TextIndexConfig,
    files: DerivedFiles,
    metrics: Arc<BuildMetrics>,
    /// The Engine's indexing cores (`cpu.max_indexing_cores`), for a text build's analysis.
    cores: Option<Cores>,
}

/// What every build of a Searcher's definitions reports.
pub(crate) struct BuildMetrics {
    spill_runs: Counter,
    merge_passes: Counter,
    /// The largest heap any build held, its buffers included.
    peak: AtomicU64,
    peak_gauge: Gauge,
}

impl BuildMetrics {
    /// Metric handles bind to the recorder in scope here.
    pub fn new() -> Self {
        let spill_runs = metrics::counter!(super::metric_names::INDEX_SPILL_RUNS);
        spill_runs.increment(0);
        let merge_passes = metrics::counter!(super::metric_names::INDEX_MERGE_PASSES);
        merge_passes.increment(0);
        Self {
            spill_runs,
            merge_passes,
            peak: AtomicU64::new(0),
            peak_gauge: metrics::gauge!(super::metric_names::INDEX_BUILD_PEAK_BYTES),
        }
    }
}

fn failed(e: FormatError) -> IndexBuildError {
    IndexBuildError::Failed(format!("encoding an index file: {e}"))
}

/// A [`PostingsWriter`] that splits its term into impact tiers (ADR-0014) as the postings
/// stream in. The first [`TIER_SAMPLE_BLOCKS`] blocks' worth wait, and a term no longer than
/// that is one tier. Past it, the cuts are the BM25 tf parts (the configured `k1` and `b`, the
/// sample's mean field length) at the sample's [`TIER_TOPS`], and each posting goes to the
/// first tier whose cut it reaches. Only the term's own postings decide, so a merge and a
/// rebuild over the same Rowset cut alike.
///
/// shortcut: the cuts come from the term's first postings in ordinal (ingest) order; cut from
/// a pass over the whole term if tier sizes drift where early documents differ from later ones.
struct TermWriter {
    w: PostingsWriter,
    k1: f64,
    b: f64,
    sample: Vec<Posting>,
    cap: usize,
    /// Set once the sample is cut.
    cut: Option<(Bm25, Vec<f64>)>,
}

impl TermWriter {
    fn new(config: &TextIndexConfig, rowset_len: u64) -> Result<Self, IndexBuildError> {
        let block = config.postings_block_docs;
        Ok(Self {
            w: PostingsWriter::new(block, rowset_len).map_err(failed)?,
            k1: config.bm25_k1,
            b: config.bm25_b,
            sample: Vec::new(),
            cap: block as usize * TIER_SAMPLE_BLOCKS,
            cut: None,
        })
    }

    /// Adds the term's next posting; filled blocks are appended to `out`.
    fn push(&mut self, p: Posting, out: &mut Vec<u8>) -> Result<(), IndexBuildError> {
        if self.cut.is_none() {
            if self.sample.len() < self.cap {
                self.sample.push(p);
                return Ok(());
            }
            self.cut = Some(self.cuts());
            for q in std::mem::take(&mut self.sample) {
                self.route(q, out)?;
            }
        }
        self.route(p, out)
    }

    fn cuts(&self) -> (Bm25, Vec<f64>) {
        let n = self.sample.len();
        let lens: f64 = self.sample.iter().map(|p| f64::from(p.len)).sum();
        let bm25 = Bm25 {
            k1: self.k1,
            b: self.b,
            avgdl: lens / n as f64,
        };
        let mut parts: Vec<f64> = self
            .sample
            .iter()
            .map(|p| bm25.tf_part(p.tf, p.len))
            .collect();
        parts.sort_unstable_by(|a, b| b.total_cmp(a));
        let at = |f: f64| parts[((n as f64 * f).ceil() as usize).clamp(1, n) - 1];
        (bm25, TIER_TOPS.iter().map(|&f| at(f)).collect())
    }

    fn route(&mut self, p: Posting, out: &mut Vec<u8>) -> Result<(), IndexBuildError> {
        let (bm25, cuts) = self.cut.as_ref().expect("cut before routing");
        let part = bm25.tf_part(p.tf, p.len);
        let tier = cuts.iter().take_while(|&&c| part < c).count();
        self.w.push(p, tier, out).map_err(failed)
    }

    /// Bytes held: the sample and the writer's.
    fn heap_bytes(&self) -> usize {
        self.w.heap_bytes() + self.sample.capacity() * std::mem::size_of::<Posting>()
    }

    /// Appends the rest of the term and its tail to `out`; what the lexicon records.
    fn finish(mut self, out: &mut Vec<u8>) -> Result<PayloadInfo, IndexBuildError> {
        for p in std::mem::take(&mut self.sample) {
            self.w.push(p, 0, out).map_err(failed)?;
        }
        self.w.finish(out).map_err(failed)
    }
}

fn corrupt_spill() -> IndexBuildError {
    IndexBuildError::Failed("a spill run ends inside a record".into())
}

/// A build's one spill file: runs, then lexicon pages, appended; read back by position.
struct Spill {
    files: DerivedFiles,
    rel: String,
    file: Option<Box<dyn FsFile>>,
    len: u64,
}

impl Spill {
    fn new(common: &Common, segment: &SegmentBuild) -> Self {
        Self {
            files: common.files.clone(),
            rel: format!(
                "{INDEXES_DIR}/d{}-s{:06}-spill.tmp",
                common.id, segment.segment_id
            ),
            file: None,
            len: 0,
        }
    }

    /// Appends `bytes`, creating the file first; returns where they start.
    fn append(&mut self, bytes: &[u8]) -> Result<u64, IndexBuildError> {
        if self.file.is_none() {
            let path = self.files.root.join(&self.rel);
            // A leftover of a step whose cleanup failed would make `create` refuse.
            match self.files.fs.remove(&path) {
                Ok(()) => {}
                Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
            self.file = Some(self.files.fs.create(&path)?);
        }
        let at = self.len;
        self.file.as_mut().expect("created above").append(bytes)?;
        self.len += bytes.len() as u64;
        Ok(at)
    }

    /// Copies `[from, len)` to `out` in pieces.
    fn copy_to(&self, from: u64, out: &mut IndexFile, piece: usize) -> Result<(), IndexBuildError> {
        let mut r = RunReader::new(from, self.len - from);
        while r.pos < r.end {
            let n = piece.min((r.end - r.pos) as usize);
            out.append(r.take(self, n, piece)?)?;
        }
        Ok(())
    }

    fn file(&self) -> Result<&dyn FsFile, IndexBuildError> {
        self.file.as_deref().ok_or_else(corrupt_spill)
    }
}

impl Drop for Spill {
    fn drop(&mut self) {
        if self.file.take().is_none() {
            return;
        }
        // Best effort: whatever stays behind is removed when the next Deriver starts.
        match self.files.fs.remove(&self.files.root.join(&self.rel)) {
            Ok(()) | Err(FsError::Crashed) => {}
            Err(error) => tracing::warn!(%error, rel = self.rel, "removing a spill file failed"),
        }
    }
}

/// Sequential reads of one run `[pos, end)` of the spill file, a piece at a time.
struct RunReader {
    pos: u64,
    end: u64,
    buf: Vec<u8>,
    at: usize,
}

impl RunReader {
    fn new(offset: u64, len: u64) -> Self {
        Self {
            pos: offset,
            end: offset + len,
            buf: Vec::new(),
            at: 0,
        }
    }

    fn done(&self) -> bool {
        self.at == self.buf.len() && self.pos == self.end
    }

    /// Buffers the next `n` bytes of the run, or as many as it has left.
    fn fill(&mut self, spill: &Spill, n: usize, piece: usize) -> Result<(), IndexBuildError> {
        if self.buf.len() - self.at < n {
            self.buf.drain(..self.at);
            self.at = 0;
            // Up to a piece in all, so a partial record left behind never doubles the buffer.
            let want = (n.max(piece) - self.buf.len()).min((self.end - self.pos) as usize);
            let start = self.buf.len();
            self.buf.resize(start + want, 0);
            spill.file()?.read_at(self.pos, &mut self.buf[start..])?;
            self.pos += want as u64;
        }
        Ok(())
    }

    /// The next `n` bytes of the run.
    fn take(&mut self, spill: &Spill, n: usize, piece: usize) -> Result<&[u8], IndexBuildError> {
        self.fill(spill, n, piece)?;
        if self.buf.len() - self.at < n {
            return Err(corrupt_spill());
        }
        let out = &self.buf[self.at..self.at + n];
        self.at += n;
        Ok(out)
    }

    fn u16(&mut self, spill: &Spill, piece: usize) -> Result<u16, IndexBuildError> {
        Ok(u16::from_le_bytes(
            self.take(spill, 2, piece)?.try_into().unwrap(),
        ))
    }

    fn u32(&mut self, spill: &Spill, piece: usize) -> Result<u32, IndexBuildError> {
        Ok(u32::from_le_bytes(
            self.take(spill, 4, piece)?.try_into().unwrap(),
        ))
    }

    /// The next LEB128 `u32`.
    fn varint(&mut self, spill: &Spill, piece: usize) -> Result<u32, IndexBuildError> {
        self.fill(spill, 5, piece)?;
        varint_at(&self.buf, &mut self.at)
    }

    /// The next text posting, after the one at `last`.
    fn posting(
        &mut self,
        spill: &Spill,
        piece: usize,
        last: &mut u32,
    ) -> Result<Posting, IndexBuildError> {
        self.fill(spill, POSTING_MAX, piece)?;
        posting_at(&self.buf, &mut self.at, last)
    }

    /// The next record's key (`key_len u16 | key`), `None` at the run's end.
    fn key(&mut self, spill: &Spill, piece: usize) -> Result<Option<Vec<u8>>, IndexBuildError> {
        if self.done() {
            return Ok(None);
        }
        let n = self.u16(spill, piece)? as usize;
        Ok(Some(self.take(spill, n, piece)?.to_vec()))
    }
}

/// Bytes the run readers buffer.
fn buffered(readers: &[RunReader]) -> usize {
    readers.iter().map(|r| r.buf.capacity()).sum()
}

/// Appends a keyed record's head.
fn put_key(buf: &mut Vec<u8>, key: &[u8]) {
    buf.extend_from_slice(&(key.len() as u16).to_le_bytes());
    buf.extend_from_slice(key);
}

/// What one build holds and where its spilled runs are.
struct Segment {
    common: Common,
    segment: SegmentBuild,
    /// Heap the in-memory entries hold.
    held: u64,
    /// Heap a text build's analysis batch holds beside them: its Puts and analyses not added.
    batch: u64,
    /// Rowset entries seen: every ordinal is below it.
    rowset_len: u64,
    spill: Spill,
}

impl Segment {
    fn new(common: &Common, segment: &SegmentBuild) -> Self {
        Self {
            common: common.clone(),
            segment: segment.clone(),
            held: 0,
            batch: 0,
            rowset_len: 0,
            spill: Spill::new(common, segment),
        }
    }

    fn header(&self) -> FileHeader {
        FileHeader {
            first_seq: self.segment.first_seq,
            ..self.common.header
        }
    }

    fn footer(&self, block_size: u32, doc_count: u64, sum_len: u64) -> IndexFooter {
        IndexFooter {
            field_id: self.common.field_id,
            block_size,
            rowset_id: self.segment.rowset_id,
            rowset_len: self.rowset_len,
            doc_count,
            sum_len,
            ..Default::default()
        }
    }

    fn see(&mut self, ordinal: u32) -> Result<(), IndexBuildError> {
        if u64::from(ordinal) != self.rowset_len {
            return Err(IndexBuildError::Failed(format!(
                "ordinal {ordinal} out of order"
            )));
        }
        self.rowset_len += 1;
        Ok(())
    }

    /// Records that the build holds `bytes`, and its analysis batch, refusing more than its
    /// memory.
    fn track(&self, bytes: u64) -> Result<(), IndexBuildError> {
        let bytes = bytes + self.batch;
        if bytes > self.segment.memory_bytes {
            return Err(IndexBuildError::OverBudget {
                needed: bytes,
                budget: self.segment.memory_bytes,
            });
        }
        let m = &self.common.metrics;
        // Relaxed: a statistic; nothing is ordered by it.
        let peak = m.peak.fetch_max(bytes, Ordering::Relaxed).max(bytes);
        m.peak_gauge.set(peak as f64);
        Ok(())
    }

    /// Whether the entries in memory have reached half the build's memory: time to spill.
    fn full(&self) -> bool {
        self.held >= self.segment.memory_bytes / 2
    }

    /// Makes room for `n` more on `list`, charging its growth: by doubling, but at most `n`
    /// past half the share, where [`Self::full`] spills, so the spill's buffer still fits
    /// beside it.
    fn reserve<T>(&mut self, list: &mut Vec<T>, n: usize) {
        if list.capacity() - list.len() < n {
            let size = std::mem::size_of::<T>();
            let room = (self.segment.memory_bytes / 2).saturating_sub(self.held) as usize / size;
            let cap = list.capacity();
            list.reserve_exact(cap.max(4).min(room).max(n));
            self.held += ((list.capacity() - cap) * size) as u64;
        }
    }

    /// Pushes `x` onto `list`, charging its growth as [`Self::reserve`].
    fn push<T>(&mut self, list: &mut Vec<T>, x: T) {
        self.reserve(list, 1);
        list.push(x);
    }

    /// Bytes per read or write when `sources` runs are merged: together at most a quarter of
    /// the build's memory, beside what the writers hold.
    fn piece(&self, sources: usize) -> usize {
        ((self.segment.memory_bytes as usize / 4) / (sources + 2)).max(MIN_PIECE)
    }

    /// The piece for merging `runs` runs, once the buffers it plans (a piece per run, and the
    /// output and pages buffers) fit the build beside what memory still holds.
    fn merge_piece(&self, runs: usize) -> Result<usize, IndexBuildError> {
        let piece = self.piece(runs);
        self.track(self.held + ((runs + 2) * piece) as u64)?;
        Ok(piece)
    }

    /// Merges `runs` a group of consecutive ones at a time, each group into one run appended
    /// to the spill file, until one pass can read them all beside what memory holds; `merge`
    /// writes a group's records through the buffer it is given. Consecutive groups keep a
    /// key's entries in ordinal order, so the finish reads what it would have read from the
    /// runs themselves. A share too small for two runs' pieces fails as one pass would.
    fn narrow(
        &mut self,
        runs: &mut Vec<(u64, u64)>,
        mut merge: impl FnMut(
            &mut Segment,
            &mut [RunReader],
            &mut Vec<u8>,
            usize,
        ) -> Result<(), IndexBuildError>,
    ) -> Result<(), IndexBuildError> {
        // `r` runs' pieces fit as `merge_piece` plans, and, unless there are only two, stay
        // above their floor: within a quarter of the share, leaving the rest to the writers.
        let fits = |seg: &Segment, r: usize| {
            let pieces = ((r + 2) * seg.piece(r)) as u64;
            let memory = seg.segment.memory_bytes;
            seg.held + seg.batch + pieces <= memory && (r <= 2 || pieces <= memory / 4)
        };
        if fits(self, runs.len()) {
            return Ok(());
        }
        let Some(fan_in) = (2..runs.len()).take_while(|&r| fits(self, r)).last() else {
            return self.merge_piece(runs.len()).map(drop);
        };
        while runs.len() > fan_in {
            let mut merged = Vec::new();
            for group in runs.chunks(fan_in) {
                if let [run] = group {
                    merged.push(*run);
                    continue;
                }
                let piece = self.merge_piece(group.len())?;
                let mut readers: Vec<RunReader> =
                    group.iter().map(|&(o, l)| RunReader::new(o, l)).collect();
                let start = self.spill.len;
                let mut buf = Vec::with_capacity(piece);
                merge(self, &mut readers, &mut buf, piece)?;
                self.spill.append(&buf)?;
                merged.push((start, self.spill.len - start));
            }
            *runs = merged;
            self.common.metrics.merge_passes.increment(1);
        }
        Ok(())
    }

    /// Appends `records` (already sorted) as one run; returns its `(offset, len)`.
    fn spill_run(
        &mut self,
        mut write: impl FnMut(&mut Vec<u8>, &mut Spill, usize) -> Result<(), IndexBuildError>,
    ) -> Result<(u64, u64), IndexBuildError> {
        let piece = self.piece(0);
        let start = self.spill.len;
        let mut buf = Vec::with_capacity(piece);
        write(&mut buf, &mut self.spill, piece)?;
        self.track(self.held + buf.capacity() as u64)?;
        self.spill.append(&buf)?;
        self.held = 0;
        self.common.metrics.spill_runs.increment(1);
        Ok((start, self.spill.len - start))
    }
}

/// Appends `buf` to `spill` once it holds a piece.
fn flush_into(buf: &mut Vec<u8>, spill: &mut Spill, piece: usize) -> Result<(), IndexBuildError> {
    if buf.len() >= piece {
        spill.append(buf)?;
        buf.clear();
    }
    Ok(())
}

/// Appends `buf` to `file` once it holds a piece.
fn flush_out(buf: &mut Vec<u8>, file: &mut IndexFile, piece: usize) -> Result<(), IndexBuildError> {
    if buf.len() >= piece {
        file.append(buf)?;
        buf.clear();
    }
    Ok(())
}

/// The smallest key among the runs' current keys and memory's next one.
fn smallest<'a>(runs: &'a [Option<Vec<u8>>], memory: Option<&'a [u8]>) -> Option<Vec<u8>> {
    runs.iter()
        .flatten()
        .map(Vec::as_slice)
        .chain(memory)
        .min()
        .map(<[u8]>::to_vec)
}

/// Streams a term index's lexicon pages and footer after its payloads: pages that outgrew a
/// piece were parked in the spill file from `pages_at`.
fn finish_term_index(
    w: TermIndexWriter,
    seg: &mut Segment,
    file: &mut IndexFile,
    buf: &mut Vec<u8>,
    mut pages: Vec<u8>,
    pages_at: u64,
    piece: usize,
) -> Result<(), IndexBuildError> {
    let tail = w.finish(&mut pages).map_err(failed)?;
    file.append(buf)?;
    buf.clear();
    if seg.spill.len > pages_at {
        seg.spill.copy_to(pages_at, file, piece)?;
    }
    file.append(&pages)?;
    file.append(&tail)?;
    Ok(())
}

struct TextBuilder {
    common: Common,
    analyzer: Arc<Analyzer>,
}

impl SegmentIndexBuilder for TextBuilder {
    fn definition_id(&self) -> u64 {
        self.common.id
    }

    fn input(&self) -> BuildInput {
        BuildInput::Field(self.common.field_id)
    }

    /// A Segment without an entry was built before the definition was registered: backfill.
    fn is_stale(&self, index: Option<&SegmentIndex>) -> bool {
        index.is_none()
    }

    /// Merges the inputs' terms in key order, each term's postings input by input with their
    /// ordinals remapped and dead ones left out: the file a build over the merged Rowset
    /// writes. The footer's counts are the inputs' less the dead documents', whose lengths
    /// their postings give as they go by.
    fn merge(
        &self,
        segment: &SegmentBuild,
        inputs: &[MergeInput<'_>],
        out: &mut IndexOutput<'_>,
    ) -> Result<bool, IndexBuildError> {
        let Some(mut ins) = open_inputs(&self.common, FileKind::TextIndex, TEXT_FILE, inputs)?
        else {
            return Ok(false);
        };
        let mut seg = merged_segment(&self.common, segment, &ins);
        let block = self.common.config.postings_block_docs;
        let docs: u64 = ins.iter().map(|i| i.footer.doc_count).sum();
        let sum_len: u64 = ins.iter().map(|i| i.footer.sum_len).sum();
        let mut w = TermIndexWriter::new(
            FileKind::TextIndex,
            seg.header(),
            seg.footer(block, docs, sum_len),
            self.common.config.lexicon_page_bytes,
        )
        .map_err(failed)?;
        let piece = seg.merge_piece(ins.len())?;
        let (_, mut file) = out.create(TEXT_FILE)?;
        let mut buf = w.header_bytes().to_vec();
        let mut pages = Vec::new();
        let pages_at = seg.spill.len;
        let mut heads = ins
            .iter_mut()
            .map(Input::next_term)
            .collect::<Result<Vec<_>, _>>()?;
        let mut dead = vec![RoaringBitmap::new(); ins.len()];
        let (mut dead_docs, mut dead_len) = (0, 0);
        while let Some(key) = smallest_head(&heads) {
            let mut pw = TermWriter::new(&self.common.config, seg.rowset_len)?;
            let mut live = 0;
            for ((input, head), dead) in ins.iter_mut().zip(&mut heads).zip(&mut dead) {
                let Some((_, entry)) = head.take_if(|(k, _)| *k == key) else {
                    continue;
                };
                input.postings(&entry, piece, |p| match input.remap.get(p.ordinal) {
                    Some(ordinal) => {
                        live += 1;
                        pw.push(Posting { ordinal, ..p }, &mut buf)?;
                        flush_out(&mut buf, &mut file, piece)
                    }
                    None => {
                        if dead.insert(p.ordinal) {
                            (dead_docs, dead_len) = (dead_docs + 1, dead_len + u64::from(p.len));
                        }
                        Ok(())
                    }
                })?;
                *head = input.next_term()?;
            }
            // Every posting dead: the term goes with them.
            if live == 0 {
                continue;
            }
            let skips = pw.heap_bytes();
            let info = pw.finish(&mut buf)?;
            w.add(&key, &info, &mut pages).map_err(failed)?;
            let buffers = buf.capacity() + pages.capacity();
            seg.track((buffers + skips + w.heap_bytes()) as u64)?;
            flush_out(&mut buf, &mut file, piece)?;
            flush_into(&mut pages, &mut seg.spill, piece)?;
        }
        w.set_doc_counts(docs - dead_docs, sum_len - dead_len)
            .map_err(failed)?;
        finish_term_index(w, &mut seg, &mut file, &mut buf, pages, pages_at, piece)?;
        file.finish()?;
        Ok(true)
    }

    fn begin(&self, segment: &SegmentBuild) -> Result<Box<dyn SegmentIndexBuild>, IndexBuildError> {
        Ok(Box::new(TextBuild {
            seg: Segment::new(&self.common, segment),
            analyzer: Arc::clone(&self.analyzer),
            postings: Default::default(),
            runs: Vec::new(),
            doc_count: 0,
            sum_len: 0,
            pending: Vec::new(),
            pending_bytes: 0,
            taken: CoresTaken::default(),
        }))
    }
}

/// One document's distinct terms with their counts, and its field length.
type Analysed = (u32, Vec<(String, u32)>, u32);

/// Heap a document's analysis holds.
fn analysed_bytes((_, terms, _): &Analysed) -> u64 {
    let entries = terms.capacity() * std::mem::size_of::<(String, u32)>();
    (std::mem::size_of::<Analysed>() + entries + terms.iter().map(|(t, _)| t.len()).sum::<usize>())
        as u64
}

/// Bytes a document's term counts hold per distinct term beside the term itself: its entry
/// (32 B), the table's spare slots and control bytes, the term's allocation, and the old table
/// beside the new one while it grows.
const COUNT_OVERHEAD: u64 = 96;

/// The bytes one document's term counts may hold, on an analysis thread or as one slice: a
/// sixteenth of the share (up to four threads count at once), but at least 4 KiB, below which
/// slicing would re-analyse documents for nothing.
fn count_limit(memory_bytes: u64) -> u64 {
    (memory_bytes / 16).max(4 << 10)
}

/// A document's distinct terms with their counts.
type TermCounts = foldhash::HashMap<String, u32>;

/// The terms of `put`'s `field`, analysed one string at a time as it is decoded (one held):
/// the count of each term whose hash's low `bits` bits are `r`, and the field's length (every
/// term's). `None` once the counts would hold more than `limit` bytes; `grew` is told of their
/// growth string by string, to charge it. Also returns the bytes the counts hold.
fn term_counts(
    analyzer: &Analyzer,
    put: &Put,
    field: u16,
    (bits, r): (u32, u64),
    limit: u64,
    grew: &mut dyn FnMut(u64),
) -> (Option<(TermCounts, u32)>, u64) {
    use std::hash::BuildHasher;
    let hasher = std::hash::BuildHasherDefault::<std::hash::DefaultHasher>::default();
    let mask = (1u64 << bits) - 1;
    let mut tf = TermCounts::default();
    let (mut len, mut bytes, mut buf) = (0u32, 0u64, String::new());
    field_values(put, field, |v| {
        let Value::Text(text) = v else { return true };
        let before = bytes;
        analyzer.each_term_memo(&text, &mut buf, |term| {
            len += 1;
            if bits > 0 && hasher.hash_one(term) & mask != r {
                return;
            }
            // Only a term new to the document allocates.
            match tf.get_mut(term) {
                Some(n) => *n += 1,
                None => {
                    bytes += term.len() as u64 + COUNT_OVERHEAD;
                    tf.insert(term.to_owned(), 1);
                }
            }
        });
        if bytes > before {
            grew(bytes - before);
        }
        bytes <= limit
    });
    ((bytes <= limit).then_some((tf, len)), bytes)
}

/// One term's postings in a text build's memory, encoded as its run record holds them:
/// `(ordinal gap | tf | len)` LEB128 `u32`s, the first gap from 0. About a quarter of three
/// `u32`s, so a run covers more documents and repeats fewer keys.
#[derive(Default)]
struct Term {
    count: u32,
    /// The last posting's ordinal.
    last: u32,
    bytes: Vec<u8>,
}

impl Term {
    fn push(&mut self, seg: &mut Segment, p: Posting) {
        seg.reserve(&mut self.bytes, POSTING_MAX);
        for v in [p.ordinal - self.last, p.tf, p.len] {
            put_varint(&mut self.bytes, v);
        }
        (self.count, self.last) = (self.count + 1, p.ordinal);
    }

    fn for_each(
        &self,
        mut f: impl FnMut(Posting) -> Result<(), IndexBuildError>,
    ) -> Result<(), IndexBuildError> {
        let (mut at, mut last) = (0, 0);
        for _ in 0..self.count {
            f(posting_at(&self.bytes, &mut at, &mut last)?)?;
        }
        Ok(())
    }
}

/// The LEB128 `u32` at `buf[*at..]`, read in place: the merge's hot loop, which taking bytes
/// into thoth-format's per-byte checked `Reader` slowed by half (thoth-ng-0m1).
#[inline]
fn varint_at(buf: &[u8], at: &mut usize) -> Result<u32, IndexBuildError> {
    let mut v = 0;
    for (i, &b) in buf
        .get(*at..)
        .unwrap_or_default()
        .iter()
        .take(5)
        .enumerate()
    {
        v |= u32::from(b & 0x7f) << (7 * i);
        if b < 0x80 {
            *at += i + 1;
            return Ok(v);
        }
    }
    Err(corrupt_spill())
}

/// The text posting at `buf[*at..]`, after the one at `last`.
#[inline]
fn posting_at(buf: &[u8], at: &mut usize, last: &mut u32) -> Result<Posting, IndexBuildError> {
    *last = last
        .checked_add(varint_at(buf, at)?)
        .ok_or_else(corrupt_spill)?;
    Ok(Posting {
        ordinal: *last,
        tf: varint_at(buf, at)?,
        len: varint_at(buf, at)?,
    })
}

/// Feeds `f` the postings of the text run record whose key `r` just read.
fn read_postings(
    r: &mut RunReader,
    spill: &Spill,
    piece: usize,
    mut f: impl FnMut(Posting) -> Result<(), IndexBuildError>,
) -> Result<(), IndexBuildError> {
    let mut last = 0;
    for _ in 0..r.varint(spill, piece)? {
        f(r.posting(spill, piece, &mut last)?)?;
    }
    Ok(())
}

/// Merges a group of text runs into one run: each key's postings run by run, re-encoded as
/// one record whose gaps start from 0 again.
fn merge_text_runs(
    seg: &mut Segment,
    readers: &mut [RunReader],
    buf: &mut Vec<u8>,
    piece: usize,
) -> Result<(), IndexBuildError> {
    let mut keys = Vec::with_capacity(readers.len());
    for r in readers.iter_mut() {
        keys.push(r.key(&seg.spill, piece)?);
    }
    while let Some(key) = smallest(&keys, None) {
        let mut counts = vec![0u32; readers.len()];
        for ((r, k), c) in readers.iter_mut().zip(&keys).zip(&mut counts) {
            if k.as_deref() == Some(&key[..]) {
                *c = r.varint(&seg.spill, piece)?;
            }
        }
        put_key(buf, &key);
        put_varint(buf, counts.iter().sum());
        let mut last = 0;
        for ((r, k), &c) in readers.iter_mut().zip(&mut keys).zip(&counts) {
            if k.as_deref() != Some(&key[..]) {
                continue;
            }
            let mut prev = 0;
            for _ in 0..c {
                let p = r.posting(&seg.spill, piece, &mut prev)?;
                for v in [p.ordinal - last, p.tf, p.len] {
                    put_varint(buf, v);
                }
                last = p.ordinal;
                flush_into(buf, &mut seg.spill, piece)?;
            }
            *k = r.key(&seg.spill, piece)?;
        }
        seg.track(seg.held + (buffered(readers) + buf.capacity()) as u64)?;
        flush_into(buf, &mut seg.spill, piece)?;
    }
    Ok(())
}

/// A text build's run records: `key_len u16 | key | count varint |` its [`Term`]'s bytes.
struct TextBuild {
    seg: Segment,
    analyzer: Arc<Analyzer>,
    /// In hash order: one lookup per posting, where a tree took a dozen key comparisons. Sorted
    /// when spilled or finished.
    postings: foldhash::HashMap<String, Term>,
    runs: Vec<(u64, u64)>,
    doc_count: u64,
    sum_len: u64,
    /// Puts not analysed yet (their payloads only), and the bytes they hold.
    pending: Vec<(u32, Put)>,
    pending_bytes: u64,
    /// Its analysis batches' workers, for the Pack line (thoth-ng-uhgc).
    taken: CoresTaken,
}

/// `postings` in term order.
fn sorted(postings: &foldhash::HashMap<String, Term>) -> Vec<(&String, &Term)> {
    let mut terms: Vec<_> = postings.iter().collect();
    terms.sort_unstable_by_key(|&(t, _)| t);
    terms
}

impl TextBuild {
    /// Analyses the pending Puts, `CHUNK_DOCS` at a time on this thread and on up to
    /// `ANALYSIS_WORKERS` indexing cores, each taken once free, at the batch's start or between
    /// its chunks, and held to the batch's end; adds their terms in ordinal order, so the build
    /// is the same on any number of threads.
    fn analyse(&mut self) -> Result<(), IndexBuildError> {
        use std::sync::atomic::AtomicUsize;
        let pending = std::mem::take(&mut self.pending);
        let chunks: Vec<&[(u32, Put)]> = pending.chunks(CHUNK_DOCS).collect();
        let (analyzer, field) = (Arc::clone(&self.analyzer), self.seg.common.field_id);
        // Analyses' bytes not yet added, and term counts' as they grow.
        let held = AtomicU64::new(0);
        let limit = count_limit(self.seg.segment.memory_bytes);
        // A document's analysis, or its ordinal once its counts outgrow `limit`.
        let analyse = |chunk: &[(u32, Put)]| -> Vec<Result<Analysed, u32>> {
            let doc = |&(ordinal, ref put): &(u32, Put)| {
                // Relaxed: byte counts; the channel orders the chunk itself.
                let mut grew = |b| {
                    held.fetch_add(b, Ordering::Relaxed);
                };
                let (counts, bytes) = term_counts(&analyzer, put, field, (0, 0), limit, &mut grew);
                let doc = counts
                    .map(|(tf, len)| (ordinal, tf.into_iter().collect(), len))
                    .ok_or(ordinal);
                held.fetch_add(doc.as_ref().map_or(0, analysed_bytes), Ordering::Relaxed);
                held.fetch_sub(bytes, Ordering::Relaxed);
                doc
            };
            chunk.iter().map(doc).collect()
        };
        let asked = ANALYSIS_WORKERS.min(chunks.len().saturating_sub(1));
        let cores = self.seg.common.cores.clone();
        let (mut got, mut mine) = (0, 0);
        let next = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::channel();
            let mut tx = Some(tx);
            let mut ready = BTreeMap::new();
            for want in 0..chunks.len() {
                let docs = loop {
                    if let Some(docs) = ready.remove(&want) {
                        break docs;
                    }
                    // Not analysed yet: first a worker on each indexing core free now, at the
                    // batch's start and between its chunks, while two are left. Placing takes
                    // every free core for each of its batches and gives them back after it, so
                    // taken at the batch's start only they were 1.26 of 3 (thoth-ng-uhgc).
                    while got < asked && next.load(Ordering::Relaxed) + 1 < chunks.len() {
                        let Some(core) = cores.as_ref().and_then(Cores::try_take) else {
                            break;
                        };
                        let Some(tx) = tx.clone() else { break };
                        let (next, chunks, analyse) = (&next, &chunks, &analyse);
                        std::thread::Builder::new()
                            .name("thoth-derived".into())
                            .spawn_scoped(scope, move || {
                                let _core = core;
                                loop {
                                    let i = next.fetch_add(1, Ordering::Relaxed);
                                    let Some(chunk) = chunks.get(i) else { return };
                                    if tx.send((i, analyse(chunk))).is_err() {
                                        return;
                                    }
                                }
                            })
                            .expect("spawn a text analysis thread");
                        got += 1;
                    }
                    // Then the next chunk here, or wait for a worker's.
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let (i, docs) = match chunks.get(i) {
                        Some(chunk) => {
                            mine += 1;
                            (i, analyse(chunk))
                        }
                        None => {
                            // No worker starts now: one that failed has hung up.
                            drop(tx.take());
                            rx.recv().expect("a worker analyses every chunk it took")
                        }
                    };
                    ready.insert(i, docs);
                };
                for (doc, (_, put)) in docs.into_iter().zip(chunks[want]) {
                    self.seg.batch = self.pending_bytes + held.load(Ordering::Relaxed);
                    match doc {
                        Ok(doc) => {
                            held.fetch_sub(analysed_bytes(&doc), Ordering::Relaxed);
                            self.add_terms(doc)?;
                        }
                        Err(ordinal) => self.add_sliced(ordinal, put)?,
                    }
                }
            }
            Ok::<_, IndexBuildError>(())
        })?;
        if !chunks.is_empty() {
            let t = &mut self.taken;
            t.analysis_batches += 1;
            t.analysis_asked += asked as u64;
            t.analysis_got += got as u64;
            t.analysis_chunks += chunks.len() as u64;
            t.analysis_worker_chunks += (chunks.len() - mine) as u64;
        }
        self.pending_bytes = 0;
        self.seg.batch = 0;
        Ok(())
    }

    fn add_terms(&mut self, (ordinal, tf, len): Analysed) -> Result<(), IndexBuildError> {
        if len == 0 {
            return Ok(());
        }
        self.doc_count += 1;
        self.sum_len += u64::from(len);
        // Counted on an analysis thread: its postings are bounded with its counts.
        self.add_postings(ordinal, len, tf, u64::MAX)
    }

    /// Adds a document's postings, spilling once memory is full after them, or mid-document
    /// once they take it to `spill_at` bytes: a term has one posting per document, in one run,
    /// and runs stay in ordinal order.
    fn add_postings(
        &mut self,
        ordinal: u32,
        len: u32,
        tf: impl IntoIterator<Item = (String, u32)>,
        spill_at: u64,
    ) -> Result<(), IndexBuildError> {
        for (term, tf) in tf {
            let t = match self.postings.entry(term) {
                HashEntry::Occupied(e) => e.into_mut(),
                HashEntry::Vacant(e) => {
                    self.seg.held += e.key().len() as u64 + TERM_OVERHEAD;
                    e.insert(Term::default())
                }
            };
            t.push(&mut self.seg, Posting { ordinal, tf, len });
            if self.seg.held >= spill_at {
                self.seg.track(self.seg.held)?;
                self.spill()?;
            }
        }
        self.seg.track(self.seg.held)?;
        if self.seg.full() {
            self.spill()?;
        }
        Ok(())
    }

    /// Adds a document whose term counts outgrew an analysis thread's [`count_limit`], on this
    /// thread, a slice of its terms at a time: the halves by one bit of the term's hash, each
    /// halved by one more bit while its counts outgrow the same limit. Its postings spill
    /// mid-document past five-eighths of the share. Each slice re-analyses the document,
    /// costing time but no memory, so a document of any number of distinct terms is added
    /// within the share (thoth-ng-ds2.71); its postings are the ones one count of the whole
    /// document gives.
    fn add_sliced(&mut self, ordinal: u32, put: &Put) -> Result<(), IndexBuildError> {
        let (analyzer, field) = (Arc::clone(&self.analyzer), self.seg.common.field_id);
        let (batch, mut counted) = (self.seg.batch, false);
        let mut slices = vec![(1, 1), (1, 0)];
        while let Some((bits, r)) = slices.pop() {
            // Past 63 bits a slice is one hash: taken whatever it holds.
            let limit = match bits {
                63.. => u64::MAX,
                _ => count_limit(self.seg.segment.memory_bytes),
            };
            let (counts, bytes) = term_counts(&analyzer, put, field, (bits, r), limit, &mut |_| {});
            let Some((tf, len)) = counts else {
                slices.extend([(bits + 1, r), (bits + 1, r | 1 << bits)]);
                continue;
            };
            if len == 0 {
                return Ok(());
            }
            if !counted {
                counted = true;
                self.doc_count += 1;
                self.sum_len += u64::from(len);
            }
            // The counts are held while they become postings.
            self.seg.batch = batch + bytes;
            // Five-eighths of the share: an eighth left for the spill's piece.
            self.add_postings(ordinal, len, tf, self.seg.segment.memory_bytes / 8 * 5)?;
            self.seg.batch = batch;
        }
        Ok(())
    }

    fn spill(&mut self) -> Result<(), IndexBuildError> {
        let postings = std::mem::take(&mut self.postings);
        let run = self.seg.spill_run(|buf, spill, piece| {
            for (term, t) in sorted(&postings) {
                put_key(buf, term.as_bytes());
                put_varint(buf, t.count);
                for chunk in t.bytes.chunks(piece) {
                    buf.extend_from_slice(chunk);
                    flush_into(buf, spill, piece)?;
                }
            }
            Ok(())
        })?;
        self.runs.push(run);
        Ok(())
    }
}

impl SegmentIndexBuild for TextBuild {
    fn add(&mut self, ordinal: u32, _doc_key: DocKey, put: &Put) -> Result<(), IndexBuildError> {
        self.seg.see(ordinal)?;
        // An oversized record (F11) is analysed here, never copied: the Deriver charges it
        // beside the share while anything holds it (thoth-ng-ds2.70).
        if put.payload.len() > thoth_format::limits::BLOCK_TARGET_MAX_BYTES {
            self.analyse()?;
            let (analyzer, field) = (Arc::clone(&self.analyzer), self.seg.common.field_id);
            let limit = count_limit(self.seg.segment.memory_bytes);
            let (counts, _) = term_counts(&analyzer, put, field, (0, 0), limit, &mut |_| {});
            return match counts {
                Some((tf, len)) => {
                    let doc = (ordinal, tf.into_iter().collect(), len);
                    self.seg.batch = analysed_bytes(&doc);
                    self.add_terms(doc)?;
                    self.seg.batch = 0;
                    Ok(())
                }
                None => self.add_sliced(ordinal, put),
            };
        }
        let put = Put {
            pk: Vec::new(),
            vectors: Vec::new(),
            payload_encoding: put.payload_encoding,
            payload: put.payload.clone(),
        };
        self.pending_bytes += (std::mem::size_of::<(u32, Put)>() + put.payload.len()) as u64;
        self.pending.push((ordinal, put));
        if self.pending_bytes >= self.seg.segment.memory_bytes / PENDING_SHARE {
            self.analyse()?;
        }
        Ok(())
    }

    /// The costliest build per Put: its analysis.
    fn thread_rank(&self) -> u8 {
        2
    }

    fn cores_taken(&self, taken: &mut CoresTaken) {
        let t = &self.taken;
        taken.analysis_batches += t.analysis_batches;
        taken.analysis_asked += t.analysis_asked;
        taken.analysis_got += t.analysis_got;
        taken.analysis_chunks += t.analysis_chunks;
        taken.analysis_worker_chunks += t.analysis_worker_chunks;
    }

    fn finish(mut self: Box<Self>, out: &mut IndexOutput<'_>) -> Result<(), IndexBuildError> {
        self.analyse()?;
        let block = self.seg.common.config.postings_block_docs;
        let rowset_len = self.seg.rowset_len;
        let mut w = TermIndexWriter::new(
            FileKind::TextIndex,
            self.seg.header(),
            self.seg.footer(block, self.doc_count, self.sum_len),
            self.seg.common.config.lexicon_page_bytes,
        )
        .map_err(failed)?;
        self.seg.narrow(&mut self.runs, merge_text_runs)?;
        let piece = self.seg.merge_piece(self.runs.len())?;
        let (_, mut file) = out.create(TEXT_FILE)?;
        let mut buf = w.header_bytes().to_vec();
        let mut pages = Vec::new();
        let pages_at = self.seg.spill.len;
        let mut readers: Vec<RunReader> = self
            .runs
            .iter()
            .map(|&(o, l)| RunReader::new(o, l))
            .collect();
        let mut keys = Vec::with_capacity(readers.len());
        for r in &mut readers {
            keys.push(r.key(&self.seg.spill, piece)?);
        }
        // What memory still holds, counted whole until the finish ends.
        let held = self.seg.held;
        let postings = std::mem::take(&mut self.postings);
        let mut memory = sorted(&postings).into_iter().peekable();
        while let Some(key) = smallest(&keys, memory.peek().map(|(t, _)| t.as_bytes())) {
            let mut pw = TermWriter::new(&self.seg.common.config, rowset_len)?;
            for (r, k) in readers.iter_mut().zip(&mut keys) {
                if k.as_deref() != Some(&key[..]) {
                    continue;
                }
                read_postings(r, &self.seg.spill, piece, |p| {
                    pw.push(p, &mut buf)?;
                    flush_out(&mut buf, &mut file, piece)
                })?;
                *k = r.key(&self.seg.spill, piece)?;
            }
            if memory.peek().is_some_and(|(t, _)| t.as_bytes() == key) {
                memory.next().expect("peeked").1.for_each(|p| {
                    pw.push(p, &mut buf)?;
                    flush_out(&mut buf, &mut file, piece)
                })?;
            }
            // A term's skip entries (21 B per block) are held whole until they are written.
            let skips = pw.heap_bytes();
            let info = pw.finish(&mut buf)?;
            w.add(&key, &info, &mut pages).map_err(failed)?;
            let buffers = buffered(&readers) + buf.capacity() + pages.capacity();
            self.seg
                .track(held + (buffers + skips + w.heap_bytes()) as u64)?;
            flush_out(&mut buf, &mut file, piece)?;
            flush_into(&mut pages, &mut self.seg.spill, piece)?;
        }
        finish_term_index(
            w,
            &mut self.seg,
            &mut file,
            &mut buf,
            pages,
            pages_at,
            piece,
        )?;
        file.finish()
    }
}

struct FilterBuilder(Common);

impl SegmentIndexBuilder for FilterBuilder {
    fn definition_id(&self) -> u64 {
        self.0.id
    }

    fn input(&self) -> BuildInput {
        BuildInput::Field(self.0.field_id)
    }

    fn is_stale(&self, index: Option<&SegmentIndex>) -> bool {
        index.is_none()
    }

    /// Merges the inputs' equality values by key, their bitmaps' ordinals remapped, and their
    /// numbers by `(value, ordinal)`, dead ordinals left out: the files a build over the merged
    /// Rowset writes.
    fn merge(
        &self,
        segment: &SegmentBuild,
        inputs: &[MergeInput<'_>],
        out: &mut IndexOutput<'_>,
    ) -> Result<bool, IndexBuildError> {
        let c = &self.0;
        let Some(mut equality) = open_inputs(c, FileKind::EqualityIndex, EQUALITY_FILE, inputs)?
        else {
            return Ok(false);
        };
        let Some(numbers) = open_inputs(c, FileKind::NumericIndex, NUMERIC_FILE, inputs)? else {
            return Ok(false);
        };
        let mut seg = merged_segment(c, segment, &equality);
        merge_equality(&mut seg, &mut equality, out)?;
        merge_numbers(&seg, numbers, out)?;
        Ok(true)
    }

    fn begin(&self, segment: &SegmentBuild) -> Result<Box<dyn SegmentIndexBuild>, IndexBuildError> {
        Ok(Box::new(FilterBuild {
            seg: Segment::new(&self.0, segment),
            equality: BTreeMap::new(),
            numbers: Vec::new(),
            equality_runs: Vec::new(),
            numeric_runs: Vec::new(),
            equality_docs: 0,
            numeric_docs: 0,
        }))
    }
}

/// A filter build's runs: equality records `key_len u16 | key | len u32 | portable Roaring
/// bitmap`, numeric records `kind u8 | key u64 | ordinal u32` in [`Number::sort_key`] order.
struct FilterBuild {
    seg: Segment,
    equality: BTreeMap<Vec<u8>, RoaringBitmap>,
    numbers: Vec<NumericEntry>,
    equality_runs: Vec<(u64, u64)>,
    numeric_runs: Vec<(u64, u64)>,
    equality_docs: u64,
    numeric_docs: u64,
}

const NUMERIC_RECORD: usize = 13;
/// A numeric entry as builds sort it: `(Number::sort_key, ordinal)`.
type NumericEntry = ((u8, u64), u32);

impl FilterBuild {
    /// Adds one value: `Some(true)` an equality value, `Some(false)` a number, `None` one no
    /// filter indexes.
    fn add_value(&mut self, ordinal: u32, v: &Value) -> Result<Option<bool>, IndexBuildError> {
        let Some(v) = filter_value(v) else {
            return Ok(None);
        };
        let equality = match v {
            FilterValue::Int(i) => {
                self.seg
                    .push(&mut self.numbers, (Number::Int(i).sort_key(), ordinal));
                false
            }
            FilterValue::Float(f) => {
                self.seg
                    .push(&mut self.numbers, (Number::Float(f).sort_key(), ordinal));
                false
            }
            ref other => {
                let key = equality_key(other).expect("text and bools have keys");
                let bitmap = match self.equality.entry(key) {
                    Entry::Occupied(e) => e.into_mut(),
                    Entry::Vacant(e) => {
                        self.seg.held += e.key().len() as u64 + KEY_OVERHEAD;
                        e.insert(Default::default())
                    }
                };
                // A repeat of the value in this Put sets no new bit.
                if bitmap.insert(ordinal) {
                    self.seg.held += 4;
                }
                true
            }
        };
        if self.seg.full() {
            self.seg.track(self.seg.held)?;
            self.spill()?;
        }
        Ok(Some(equality))
    }

    fn spill(&mut self) -> Result<(), IndexBuildError> {
        let equality = std::mem::take(&mut self.equality);
        let mut numbers = std::mem::take(&mut self.numbers);
        numbers.sort_unstable();
        numbers.dedup();
        let run = self.seg.spill_run(|buf, spill, piece| {
            for (key, b) in &equality {
                put_key(buf, key);
                buf.extend_from_slice(&(b.serialized_size() as u32).to_le_bytes());
                b.serialize_into(&mut *buf)
                    .expect("writing to a Vec cannot fail");
                flush_into(buf, spill, piece)?;
            }
            Ok(())
        })?;
        self.equality_runs.push(run);
        let run = self.seg.spill_run(|buf, spill, piece| {
            for &e in &numbers {
                put_number(buf, e);
                flush_into(buf, spill, piece)?;
            }
            Ok(())
        })?;
        self.numeric_runs.push(run);
        Ok(())
    }

    fn finish_equality(&mut self, out: &mut IndexOutput<'_>) -> Result<(), IndexBuildError> {
        let seg = &mut self.seg;
        let rowset_len = seg.rowset_len;
        let mut w = TermIndexWriter::new(
            FileKind::EqualityIndex,
            seg.header(),
            seg.footer(0, self.equality_docs, 0),
            seg.common.config.lexicon_page_bytes,
        )
        .map_err(failed)?;
        seg.narrow(&mut self.equality_runs, merge_equality_runs)?;
        let piece = seg.merge_piece(self.equality_runs.len())?;
        let (_, mut file) = out.create(EQUALITY_FILE)?;
        let mut buf = w.header_bytes().to_vec();
        let mut pages = Vec::new();
        let pages_at = seg.spill.len;
        let mut readers: Vec<RunReader> = self
            .equality_runs
            .iter()
            .map(|&(o, l)| RunReader::new(o, l))
            .collect();
        let mut keys = Vec::with_capacity(readers.len());
        for r in &mut readers {
            keys.push(r.key(&seg.spill, piece)?);
        }
        let held = seg.held;
        let mut memory = std::mem::take(&mut self.equality).into_iter().peekable();
        while let Some(key) = smallest(&keys, memory.peek().map(|(k, _)| k.as_slice())) {
            // shortcut: one value's bitmap is held whole, up to an eighth of the Rowset's
            // ordinals in bytes (thoth-ng-ds2.36).
            let mut bitmap = union_runs(seg, &mut readers, &mut keys, &key, piece)?;
            if memory.peek().is_some_and(|(k, _)| *k == key) {
                bitmap |= memory.next().expect("peeked").1;
            }
            bitmap.optimize();
            let payload = encode_bitmap(&bitmap, rowset_len).map_err(failed)?;
            w.add(&key, &payload.info().map_err(failed)?, &mut pages)
                .map_err(failed)?;
            buf.extend_from_slice(&payload.bytes);
            // One value's bitmap is held whole, and once more encoded.
            let buffers = buffered(&readers) + buf.capacity() + pages.capacity();
            let bitmap_bytes = 2 * bitmap.serialized_size();
            seg.track(held + (buffers + bitmap_bytes + w.heap_bytes()) as u64)?;
            flush_out(&mut buf, &mut file, piece)?;
            flush_into(&mut pages, &mut seg.spill, piece)?;
        }
        finish_term_index(w, seg, &mut file, &mut buf, pages, pages_at, piece)?;
        file.finish()
    }

    fn finish_numeric(&mut self, out: &mut IndexOutput<'_>) -> Result<(), IndexBuildError> {
        self.seg
            .narrow(&mut self.numeric_runs, merge_numeric_runs)?;
        let seg = &self.seg;
        let mut w = NumericIndexWriter::new(
            seg.header(),
            seg.footer(
                seg.common.config.numeric_block_entries,
                self.numeric_docs,
                0,
            ),
        )
        .map_err(failed)?;
        let piece = seg.merge_piece(self.numeric_runs.len())?;
        let (_, mut file) = out.create(NUMERIC_FILE)?;
        let mut buf = w.header_bytes().to_vec();
        let mut readers: Vec<RunReader> = self
            .numeric_runs
            .iter()
            .map(|&(o, l)| RunReader::new(o, l))
            .collect();
        let mut memory = std::mem::take(&mut self.numbers);
        memory.sort_unstable();
        let mut memory = memory.into_iter();
        // The next entry of each source, the memory last, merged smallest first.
        let mut heap = BinaryHeap::new();
        let next_run = |r: &mut RunReader| next_number(r, &seg.spill, piece);
        for (i, r) in readers.iter_mut().enumerate() {
            if let Some(e) = next_run(r)? {
                heap.push(Reverse((e, i)));
            }
        }
        let mem_source = readers.len();
        if let Some(e) = memory.next() {
            heap.push(Reverse((e, mem_source)));
        }
        let mut last = None;
        while let Some(Reverse((e, source))) = heap.pop() {
            if last != Some(e) {
                let ((kind, key), o) = e;
                let n = Number::from_sort_key(kind, key).map_err(failed)?;
                w.push(n, o, &mut buf).map_err(failed)?;
                let buffers = buffered(&readers) + buf.capacity() + w.heap_bytes();
                seg.track(seg.held + buffers as u64)?;
                flush_out(&mut buf, &mut file, piece)?;
                last = Some(e);
            }
            let next = match source {
                s if s == mem_source => memory.next(),
                s => next_run(&mut readers[s])?,
            };
            if let Some(e) = next {
                heap.push(Reverse((e, source)));
            }
        }
        let tail = w.finish(&mut buf).map_err(failed)?;
        file.append(&buf)?;
        file.append(&tail)?;
        file.finish()
    }
}

/// Appends a numeric run record.
fn put_number(buf: &mut Vec<u8>, ((kind, key), o): NumericEntry) {
    buf.push(kind);
    buf.extend_from_slice(&key.to_le_bytes());
    buf.extend_from_slice(&o.to_le_bytes());
}

/// The numeric run's next record, `None` at its end.
fn next_number(
    r: &mut RunReader,
    spill: &Spill,
    piece: usize,
) -> Result<Option<NumericEntry>, IndexBuildError> {
    if r.done() {
        return Ok(None);
    }
    let b = r.take(spill, NUMERIC_RECORD, piece)?;
    let key = u64::from_le_bytes(b[1..9].try_into().unwrap());
    let o = u32::from_le_bytes(b[9..13].try_into().unwrap());
    Ok(Some(((b[0], key), o)))
}

/// Merges a group of numeric runs into one run, smallest first.
fn merge_numeric_runs(
    seg: &mut Segment,
    readers: &mut [RunReader],
    buf: &mut Vec<u8>,
    piece: usize,
) -> Result<(), IndexBuildError> {
    let mut heap = BinaryHeap::new();
    for (i, r) in readers.iter_mut().enumerate() {
        if let Some(e) = next_number(r, &seg.spill, piece)? {
            heap.push(Reverse((e, i)));
        }
    }
    while let Some(Reverse((e, i))) = heap.pop() {
        put_number(buf, e);
        seg.track(seg.held + (buffered(readers) + buf.capacity()) as u64)?;
        flush_into(buf, &mut seg.spill, piece)?;
        if let Some(e) = next_number(&mut readers[i], &seg.spill, piece)? {
            heap.push(Reverse((e, i)));
        }
    }
    Ok(())
}

/// The union of the bitmaps the equality runs whose current key is `key` hold, each such run
/// then moved on to its next key.
fn union_runs(
    seg: &Segment,
    readers: &mut [RunReader],
    keys: &mut [Option<Vec<u8>>],
    key: &[u8],
    piece: usize,
) -> Result<RoaringBitmap, IndexBuildError> {
    let mut bitmap = RoaringBitmap::new();
    for (r, k) in readers.iter_mut().zip(keys) {
        if k.as_deref() != Some(key) {
            continue;
        }
        let n = r.u32(&seg.spill, piece)? as usize;
        let bytes = r.take(&seg.spill, n, piece)?;
        bitmap |= RoaringBitmap::deserialize_from(bytes).map_err(|_| corrupt_spill())?;
        *k = r.key(&seg.spill, piece)?;
    }
    Ok(bitmap)
}

/// Merges a group of equality runs into one run: each key's bitmaps as their union.
fn merge_equality_runs(
    seg: &mut Segment,
    readers: &mut [RunReader],
    buf: &mut Vec<u8>,
    piece: usize,
) -> Result<(), IndexBuildError> {
    let mut keys = Vec::with_capacity(readers.len());
    for r in readers.iter_mut() {
        keys.push(r.key(&seg.spill, piece)?);
    }
    while let Some(key) = smallest(&keys, None) {
        let bitmap = union_runs(seg, readers, &mut keys, &key, piece)?;
        put_key(buf, &key);
        buf.extend_from_slice(&(bitmap.serialized_size() as u32).to_le_bytes());
        bitmap
            .serialize_into(&mut *buf)
            .expect("writing to a Vec cannot fail");
        // The union is held whole beside its copy in the buffer.
        let bitmap_bytes = bitmap.serialized_size();
        seg.track(seg.held + (buffered(readers) + buf.capacity() + bitmap_bytes) as u64)?;
        flush_into(buf, &mut seg.spill, piece)?;
    }
    Ok(())
}

/// One merge input's index file, read once outside the lexicon cache: its footer and
/// directory, then a lexicon page or numeric block at a time, each checked as it is read.
struct Input<'a> {
    file: Box<dyn FsFile>,
    path: PathBuf,
    footer: IndexFooter,
    lexicon: Lexicon,
    numeric: NumericDirectory,
    remap: &'a Remap,
    /// The next page or block to read.
    next: usize,
    /// The terms of the page read and not yet taken, last first.
    terms: Vec<(Vec<u8>, TermEntry)>,
}

/// Each input's `name` file of `kind`, or `None` when an input lacks one (it has no entry for
/// the definition): the merge then rebuilds it.
fn open_inputs<'a>(
    c: &Common,
    kind: FileKind,
    name: &str,
    inputs: &[MergeInput<'a>],
) -> Result<Option<Vec<Input<'a>>>, IndexBuildError> {
    let suffix = format!("-{name}");
    let mut out = Vec::with_capacity(inputs.len());
    for i in inputs {
        let Some(rel) = i
            .index
            .and_then(|x| x.files.iter().find(|f| f.ends_with(&suffix)))
        else {
            return Ok(None);
        };
        let path = c.files.root.join(rel);
        let file = c.files.fs.open(&path)?;
        let expected = Expected {
            kind,
            header: FileHeader {
                first_seq: i.segment.first_seq,
                ..c.header
            },
            field_id: c.field_id,
            rowset_id: i.segment.rowset_id,
            rowset_len: i.remap.len().into(),
        };
        let (footer, lexicon, numeric) = root(&*file, &path, &expected).map_err(|e| match e {
            SearchError::Fs(e) => IndexBuildError::Fs(e),
            e => IndexBuildError::Failed(e.to_string()),
        })?;
        out.push(Input {
            file,
            path,
            footer,
            lexicon,
            numeric,
            remap: i.remap,
            next: 0,
            terms: Vec::new(),
        });
    }
    Ok(Some(out))
}

/// The merged Segment's build state: no entries, its Rowset the inputs' live entries.
fn merged_segment(c: &Common, segment: &SegmentBuild, inputs: &[Input]) -> Segment {
    let mut seg = Segment::new(c, segment);
    seg.rowset_len = inputs.iter().map(|i| u64::from(i.remap.live())).sum();
    seg
}

/// The smallest key among the inputs' next terms.
fn smallest_head(heads: &[Option<(Vec<u8>, TermEntry)>]) -> Option<Vec<u8>> {
    heads.iter().flatten().map(|(k, _)| k).min().cloned()
}

impl Input<'_> {
    fn corrupt(&self, e: FormatError) -> IndexBuildError {
        IndexBuildError::Failed(format!("{}: {e}", self.path.display()))
    }

    fn read(&self, offset: u64, len: usize) -> Result<Vec<u8>, IndexBuildError> {
        let mut buf = vec![0u8; len];
        self.file.read_at(offset, &mut buf)?;
        Ok(buf)
    }

    /// The next term and its entry, `None` past the last.
    fn next_term(&mut self) -> Result<Option<(Vec<u8>, TermEntry)>, IndexBuildError> {
        if self.terms.is_empty() && self.next < self.lexicon.pages.len() {
            let p = &self.lexicon.pages[self.next];
            let bytes = self.read(p.offset, p.len as usize)?;
            let page = self
                .lexicon
                .decode_page(self.next, &bytes)
                .map_err(|e| self.corrupt(e))?;
            let entries = page.entries().iter().copied();
            self.terms = page.keys().into_iter().zip(entries).rev().collect();
            self.next += 1;
        }
        Ok(self.terms.pop())
    }

    /// Feeds `f` the postings of `entry` in ordinal order, its tail and every block checked:
    /// the whole payload in one read when it fits a piece, else the tail, then a block at a
    /// time, one open block per tier.
    fn postings(
        &self,
        entry: &TermEntry,
        piece: usize,
        mut f: impl FnMut(Posting) -> Result<(), IndexBuildError>,
    ) -> Result<(), IndexBuildError> {
        let (block, rowset_len) = (self.footer.block_size, self.footer.rowset_len);
        let whole = (entry.len as usize <= piece)
            .then(|| self.read(entry.offset, entry.len as usize))
            .transpose()?;
        let tail = match &whole {
            Some(w) => {
                let n = tail_len(w, entry).map_err(|e| self.corrupt(e))?;
                Cow::Borrowed(&w[w.len() - n..])
            }
            None => {
                let end = entry.offset + u64::from(entry.len);
                let guess = tail_read_len(entry, block);
                let mut t = self.read(end - guess as u64, guess)?;
                let n = tail_len(&t, entry).map_err(|e| self.corrupt(e))?;
                if n > t.len() {
                    t = self.read(end - n as u64, n)?;
                }
                t.drain(..t.len() - n);
                Cow::Owned(t)
            }
        };
        let tiers = decode_tiers(&tail, entry, block, rowset_len).map_err(|e| self.corrupt(e))?;
        let load = |t: usize, i: usize| -> Result<Vec<Posting>, IndexBuildError> {
            let (s, at) = (&tiers[t].skips[i], tiers[t].starts[i] as usize);
            let bytes = match &whole {
                Some(w) => Cow::Borrowed(&w[at..at + s.len as usize]),
                None => Cow::Owned(self.read(entry.offset + at as u64, s.len as usize)?),
            };
            let docs = block_postings(tiers[t].count, block, i);
            let prev = i.checked_sub(1).map(|p| tiers[t].skips[p].last_ordinal);
            let mut b =
                decode_postings_block(&bytes, s, docs, prev).map_err(|e| self.corrupt(e))?;
            b.reverse();
            Ok(b)
        };
        // Per tier: its next block, and the open one's postings left, reversed.
        let mut open = Vec::with_capacity(tiers.len());
        for t in 0..tiers.len() {
            open.push((1, load(t, 0)?));
        }
        loop {
            let next = (0..open.len())
                .filter_map(|t| open[t].1.last().map(|p| (p.ordinal, t)))
                .min();
            let Some((_, t)) = next else {
                return Ok(());
            };
            let (i, b) = &mut open[t];
            f(b.pop().expect("a posting is left"))?;
            if b.is_empty() && *i < tiers[t].skips.len() {
                *b = load(t, *i)?;
                *i += 1;
            }
        }
    }

    /// The next numeric entry with a live ordinal, as `(sort key, merged ordinal)`; the dead
    /// ordinals passed go into `dead`.
    fn next_number(
        &mut self,
        block: &mut std::vec::IntoIter<(Number, u32)>,
        dead: &mut RoaringBitmap,
    ) -> Result<Option<NumericEntry>, IndexBuildError> {
        loop {
            match block.next() {
                Some((n, o)) => match self.remap.get(o) {
                    Some(merged) => return Ok(Some((n.sort_key(), merged))),
                    None => {
                        dead.insert(o);
                    }
                },
                None => {
                    let Some(b) = self.numeric.blocks.get(self.next) else {
                        return Ok(None);
                    };
                    let bytes = self.read(b.offset, b.byte_len() as usize)?;
                    let entries = decode_numeric_block(&bytes, b, self.footer.rowset_len)
                        .map_err(|e| self.corrupt(e))?;
                    (*block, self.next) = (entries.into_iter(), self.next + 1);
                }
            }
        }
    }
}

/// The equality file of a merge: each value's bitmap the union of the inputs', remapped.
fn merge_equality(
    seg: &mut Segment,
    ins: &mut [Input],
    out: &mut IndexOutput<'_>,
) -> Result<(), IndexBuildError> {
    let docs: u64 = ins.iter().map(|i| i.footer.doc_count).sum();
    let mut w = TermIndexWriter::new(
        FileKind::EqualityIndex,
        seg.header(),
        seg.footer(0, docs, 0),
        seg.common.config.lexicon_page_bytes,
    )
    .map_err(failed)?;
    let piece = seg.merge_piece(ins.len())?;
    let (_, mut file) = out.create(EQUALITY_FILE)?;
    let mut buf = w.header_bytes().to_vec();
    let mut pages = Vec::new();
    let pages_at = seg.spill.len;
    let mut heads = ins
        .iter_mut()
        .map(Input::next_term)
        .collect::<Result<Vec<_>, _>>()?;
    let mut dead = vec![RoaringBitmap::new(); ins.len()];
    while let Some(key) = smallest_head(&heads) {
        let mut bitmap = RoaringBitmap::new();
        for ((input, head), dead) in ins.iter_mut().zip(&mut heads).zip(&mut dead) {
            let Some((_, entry)) = head.take_if(|(k, _)| *k == key) else {
                continue;
            };
            let bytes = input.read(entry.offset, entry.len as usize)?;
            let b = decode_bitmap(&bytes, &entry, input.footer.rowset_len)
                .map_err(|e| input.corrupt(e))?;
            for o in &b {
                match input.remap.get(o) {
                    Some(merged) => bitmap.insert(merged),
                    None => dead.insert(o),
                };
            }
            *head = input.next_term()?;
        }
        if bitmap.is_empty() {
            continue;
        }
        bitmap.optimize();
        let payload = encode_bitmap(&bitmap, seg.rowset_len).map_err(failed)?;
        w.add(&key, &payload.info().map_err(failed)?, &mut pages)
            .map_err(failed)?;
        buf.extend_from_slice(&payload.bytes);
        let buffers = buf.capacity() + pages.capacity();
        let bitmap_bytes = 2 * bitmap.serialized_size();
        seg.track((buffers + bitmap_bytes + w.heap_bytes()) as u64)?;
        flush_out(&mut buf, &mut file, piece)?;
        flush_into(&mut pages, &mut seg.spill, piece)?;
    }
    let dead_docs: u64 = dead.iter().map(RoaringBitmap::len).sum();
    w.set_doc_counts(docs - dead_docs, 0).map_err(failed)?;
    finish_term_index(w, seg, &mut file, &mut buf, pages, pages_at, piece)?;
    file.finish()
}

/// The numeric file of a merge: the inputs' entries merged by `(value, merged ordinal)`.
fn merge_numbers(
    seg: &Segment,
    mut ins: Vec<Input>,
    out: &mut IndexOutput<'_>,
) -> Result<(), IndexBuildError> {
    let docs: u64 = ins.iter().map(|i| i.footer.doc_count).sum();
    let block_entries = seg.common.config.numeric_block_entries;
    let mut w = NumericIndexWriter::new(seg.header(), seg.footer(block_entries, docs, 0))
        .map_err(failed)?;
    let piece = seg.piece(ins.len());
    let (_, mut file) = out.create(NUMERIC_FILE)?;
    let mut buf = w.header_bytes().to_vec();
    let mut blocks = vec![Vec::new().into_iter(); ins.len()];
    let mut dead = vec![RoaringBitmap::new(); ins.len()];
    // Each input's next live entry, merged smallest first.
    let mut heap = BinaryHeap::new();
    for (i, input) in ins.iter_mut().enumerate() {
        if let Some(e) = input.next_number(&mut blocks[i], &mut dead[i])? {
            heap.push(Reverse((e, i)));
        }
    }
    while let Some(Reverse((((kind, key), o), i))) = heap.pop() {
        let n = Number::from_sort_key(kind, key).map_err(failed)?;
        w.push(n, o, &mut buf).map_err(failed)?;
        seg.track((buf.capacity() + w.heap_bytes()) as u64)?;
        flush_out(&mut buf, &mut file, piece)?;
        if let Some(e) = ins[i].next_number(&mut blocks[i], &mut dead[i])? {
            heap.push(Reverse((e, i)));
        }
    }
    let dead_docs: u64 = dead.iter().map(RoaringBitmap::len).sum();
    w.set_doc_count(docs - dead_docs);
    let tail = w.finish(&mut buf).map_err(failed)?;
    file.append(&buf)?;
    file.append(&tail)?;
    file.finish()
}

impl SegmentIndexBuild for FilterBuild {
    /// Adds the Put's values one at a time as they are decoded, spilling whenever memory is
    /// full, mid-Put too: runs merge a value's ordinals by bitmap union and numbers by
    /// `(value, ordinal)` with repeats dropped, so a Put split across runs reads back whole
    /// (thoth-ng-ds2.71). Each value adds at most one entry beyond half the share before the
    /// spill, so a Put of any size makes progress within it.
    fn add(&mut self, ordinal: u32, _doc_key: DocKey, put: &Put) -> Result<(), IndexBuildError> {
        self.seg.see(ordinal)?;
        let (mut eq, mut num, mut failed) = (false, false, None);
        field_values(put, self.seg.common.field_id, |v| {
            match self.add_value(ordinal, &v) {
                Ok(Some(true)) => eq = true,
                Ok(Some(false)) => num = true,
                Ok(None) => {}
                Err(e) => failed = Some(e),
            }
            failed.is_none()
        });
        if let Some(e) = failed {
            return Err(e);
        }
        self.equality_docs += eq as u64;
        self.numeric_docs += num as u64;
        self.seg.track(self.seg.held)
    }

    fn finish(mut self: Box<Self>, out: &mut IndexOutput<'_>) -> Result<(), IndexBuildError> {
        self.finish_equality(out)?;
        self.finish_numeric(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::derived::Staging;
    use crate::fs::{Fs, RealFs};
    use crate::log::ShardIdentity;
    use crate::manifest::ManifestStore;
    use crate::search::AnalyzerConfig;
    use thoth_format::{encode_payload, PayloadEncoding};

    const IDENTITY: ShardIdentity = ShardIdentity {
        tenant_id: 1,
        collection_id: 2,
        shard_id: 3,
    };

    fn common(root: &std::path::Path, block_docs: u32) -> Common {
        Common {
            id: 1,
            field_id: 0,
            header: FileHeader {
                tenant_id: 1,
                collection_id: 2,
                origin_shard_id: 3,
                pack_id: 0,
                first_seq: 0,
                block_codec: 0,
            },
            config: TextIndexConfig {
                postings_block_docs: block_docs,
                ..TextIndexConfig::default()
            },
            files: DerivedFiles {
                fs: Arc::new(RealFs),
                root: root.to_owned(),
                read_chunk: 4096,
                shared: std::sync::Weak::new(),
            },
            metrics: Arc::new(BuildMetrics::new()),
            cores: None,
        }
    }

    fn segment(memory_bytes: u64) -> SegmentBuild {
        SegmentBuild {
            segment_id: 1,
            rowset_id: 1,
            first_seq: 1,
            last_seq: 100_000,
            tier: 0,
            memory_bytes,
        }
    }

    fn put(value: Option<Value>) -> Put {
        let fields: Vec<(u16, Value)> = value.into_iter().map(|v| (0, v)).collect();
        Put {
            pk: b"pk".to_vec(),
            vectors: vec![],
            payload_encoding: PayloadEncoding::Cbor,
            payload: encode_payload(&fields),
        }
    }

    /// Feeds `puts` in ordinal order and finishes the build into staging under `root`.
    fn run(
        root: &std::path::Path,
        mut build: Box<dyn SegmentIndexBuild>,
        puts: impl Iterator<Item = Put>,
    ) -> Result<(), IndexBuildError> {
        let key = |put_seq| DocKey {
            origin_shard_id: 3,
            put_seq,
        };
        let fs: Arc<dyn Fs> = Arc::new(RealFs);
        // Before the adds: a spill writes there.
        fs.create_dir_all(&root.join(INDEXES_DIR)).unwrap();
        for (i, p) in puts.enumerate() {
            build.add(i as u32, key(i as u64 + 1), &p)?;
        }
        let store = Arc::new(ManifestStore::open(Arc::clone(&fs), root, IDENTITY).unwrap());
        let mut staging = Staging::new(fs, root.to_owned(), store);
        let mut out = IndexOutput {
            staging: &mut staging,
            prefix: "d1-s000001".into(),
            files: Vec::new(),
        };
        build.finish(&mut out)?;
        // Renamed into place, for a test to read.
        staging
            .commit()
            .map_err(|e| IndexBuildError::Failed(e.to_string()))
    }

    #[test]
    fn a_merge_plan_beyond_the_share_is_refused_before_it_is_allocated() {
        let dir = tempfile::tempdir().unwrap();
        let mut seg = Segment::new(&common(dir.path(), 128), &segment(1000));
        // A piece is a quarter of the share over runs + 2, at least 64 bytes.
        assert_eq!(seg.merge_piece(1).unwrap(), 83);
        assert!(seg.merge_piece(14).is_err(), "16 pieces of 64 B");
        seg.held = 800;
        assert!(seg.merge_piece(1).is_err(), "what memory holds counts too");
    }

    #[test]
    fn numbers_are_charged_by_the_capacity_they_take() {
        let dir = tempfile::tempdir().unwrap();
        let c = common(dir.path(), 128);
        let mut b = FilterBuild {
            seg: Segment::new(&c, &segment(1 << 30)),
            equality: BTreeMap::new(),
            numbers: Vec::new(),
            equality_runs: Vec::new(),
            numeric_runs: Vec::new(),
            equality_docs: 0,
            numeric_docs: 0,
        };
        for i in 0..100u32 {
            b.add(
                i,
                DocKey {
                    origin_shard_id: 3,
                    put_seq: u64::from(i) + 1,
                },
                &put(Some(Value::Integer(i.into()))),
            )
            .unwrap();
        }
        let size = std::mem::size_of::<NumericEntry>();
        assert_eq!(b.seg.held as usize, b.numbers.capacity() * size);
    }

    #[test]
    fn a_run_reader_buffers_at_most_a_piece() {
        // 13-byte records read through 64-byte pieces leave a partial record behind on most
        // refills: topping it up by a whole piece used to double the buffer past the plan.
        let dir = tempfile::tempdir().unwrap();
        RealFs
            .create_dir_all(&dir.path().join(INDEXES_DIR))
            .unwrap();
        let mut spill = Spill::new(&common(dir.path(), 128), &segment(1000));
        spill.append(&[7u8; 13 * 100]).unwrap();
        let mut r = RunReader::new(0, spill.len);
        while !r.done() {
            r.take(&spill, 13, 64).unwrap();
            assert!(r.buf.capacity() <= 64, "{}", r.buf.capacity());
        }
    }

    #[test]
    fn a_text_run_reads_back_the_postings_it_was_spilled_with() {
        // The longest varints (a gap to u32::MAX, the largest tf and len), a term of one
        // posting, one long enough to cross many 64-byte pieces, and an empty run.
        let dir = tempfile::tempdir().unwrap();
        RealFs
            .create_dir_all(&dir.path().join(INDEXES_DIR))
            .unwrap();
        let c = common(dir.path(), 128);
        let mut b = TextBuild {
            seg: Segment::new(&c, &segment(1 << 20)),
            analyzer: Arc::new(Analyzer::new(&AnalyzerConfig::default())),
            postings: Default::default(),
            runs: Vec::new(),
            doc_count: 0,
            sum_len: 0,
            pending: Vec::new(),
            pending_bytes: 0,
            taken: CoresTaken::default(),
        };
        let max = u32::MAX;
        let p = |ordinal, tf, len| Posting { ordinal, tf, len };
        let mut want: BTreeMap<String, Vec<Posting>> = BTreeMap::new();
        want.insert("one".into(), vec![p(5, 1, 1)]);
        want.insert(
            "max".into(),
            vec![p(0, max, max), p(1, 1, 2), p(max, max, max)],
        );
        want.insert(
            "long".into(),
            (1..500).map(|i| p(i * 1000, i, 2 * i)).collect(),
        );
        let mut docs: BTreeMap<u32, Analysed> = BTreeMap::new();
        for (term, list) in &want {
            for q in list {
                let doc = docs.entry(q.ordinal).or_insert((q.ordinal, vec![], q.len));
                doc.1.push((term.clone(), q.tf));
            }
        }
        for doc in docs.into_values() {
            b.add_terms(doc).unwrap();
        }
        for (term, list) in &want {
            let mut got = vec![];
            b.postings[term]
                .for_each(|p| {
                    got.push(p);
                    Ok(())
                })
                .unwrap();
            assert_eq!(&got, list, "{term} in memory");
        }
        b.spill().unwrap();
        b.spill().unwrap();
        let spill = &b.seg.spill;
        let mut r = RunReader::new(b.runs[0].0, b.runs[0].1);
        let mut got = BTreeMap::new();
        while let Some(key) = r.key(spill, 64).unwrap() {
            let mut list = vec![];
            read_postings(&mut r, spill, 64, |p| {
                list.push(p);
                Ok(())
            })
            .unwrap();
            got.insert(String::from_utf8(key).unwrap(), list);
        }
        assert_eq!(got, want);
        assert_eq!(b.runs[1].1, 0);
        assert_eq!(RunReader::new(b.runs[1].0, 0).key(spill, 64).unwrap(), None);
    }

    #[test]
    fn a_growing_list_spills_at_half_the_share_instead_of_doubling_past_it() {
        // At 880 KB, 16 Ki numbers (24 B) or 32 Ki postings (12 B) take 384 KiB, under half the
        // share; one more push used to double them to 768 KiB, and the spill's 110 KB buffer
        // then outgrew the share on every retry (ds2.60).
        let memory = 880_000;
        let numbers = || (0..40_000).map(|i: i64| put(Some(Value::Integer(i.into()))));
        let text = || (0..70_000).map(|_| put(Some(Value::Text("t".into()))));
        let dir = tempfile::tempdir().unwrap();
        let build = FilterBuilder(common(dir.path(), 128)).begin(&segment(memory));
        let r = run(dir.path(), build.unwrap(), numbers());
        assert!(r.is_ok(), "{r:?}");
        let dir = tempfile::tempdir().unwrap();
        let builder = TextBuilder {
            common: common(dir.path(), 128),
            analyzer: Arc::new(Analyzer::new(&AnalyzerConfig::default())),
        };
        let build = builder.begin(&segment(memory)).unwrap();
        let r = run(dir.path(), build, text());
        assert!(r.is_ok(), "{r:?}");
    }

    #[test]
    fn a_terms_skip_table_counts_toward_the_finish() {
        // One term in 1000 documents, one posting per block: 24 KB of skip entries beside 4 KB
        // of postings. Without them the finish would fit 40 KB; with them, it needs about 52 KB.
        let puts = || (0..1000).map(|_| put(Some(Value::Text("t".into()))));
        for (memory, ok) in [(40_000, false), (60_000, true)] {
            let dir = tempfile::tempdir().unwrap();
            let builder = TextBuilder {
                common: common(dir.path(), 1),
                analyzer: Arc::new(Analyzer::new(&AnalyzerConfig::default())),
            };
            let build = builder.begin(&segment(memory)).unwrap();
            let r = run(dir.path(), build, puts());
            assert_eq!(r.is_ok(), ok, "{memory} B: {r:?}");
        }
    }

    /// `n` documents of about 1000 bytes of Zipfian (s = 1) words over 50,000, as thoth-bench's
    /// soak writes them.
    fn zipf_texts(n: usize) -> Vec<String> {
        let mix = |mut z: u64| {
            z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        };
        let vocab: Vec<String> = (0..50_000usize)
            .map(|mut r| {
                let mut w = String::from("w");
                loop {
                    w.push((b'a' + (r % 26) as u8) as char);
                    r /= 26;
                    if r == 0 {
                        return w;
                    }
                }
            })
            .collect();
        let mut sum = 0.0;
        let cdf: Vec<f64> = (1..=vocab.len())
            .map(|r| {
                sum += 1.0 / r as f64;
                sum
            })
            .collect();
        let mut x = 7u64;
        (0..n)
            .map(|_| {
                let mut t = String::new();
                while t.len() < 1000 {
                    x = mix(x);
                    let u = (x >> 11) as f64 / (1u64 << 53) as f64 * sum;
                    t.push_str(&vocab[cdf.partition_point(|&c| c < u).min(vocab.len() - 1)]);
                    t.push(' ');
                }
                t
            })
            .collect()
    }

    #[test]
    fn a_text_build_writes_the_same_file_on_any_number_of_threads() {
        // Batches of about 120 Puts, 8 chunks each; the entries spill a few runs, except in the
        // last build's 1 GiB.
        let puts: Vec<Put> = zipf_texts(4000)
            .into_iter()
            .map(|t| put(Some(Value::Text(t))))
            .collect();
        let builds = [(0, 4 << 20), (1, 4 << 20), (3, 4 << 20), (0, 1 << 30)];
        let built: Vec<Vec<(std::ffi::OsString, Vec<u8>)>> = builds
            .into_iter()
            .map(|(workers, memory)| {
                let dir = tempfile::tempdir().unwrap();
                RealFs
                    .create_dir_all(&dir.path().join(INDEXES_DIR))
                    .unwrap();
                let c = Common {
                    cores: Some(Cores::new(workers, "test")),
                    ..common(dir.path(), 128)
                };
                let mut b = TextBuild {
                    seg: Segment::new(&c, &segment(memory)),
                    analyzer: Arc::new(Analyzer::new(&AnalyzerConfig::default())),
                    postings: Default::default(),
                    runs: Vec::new(),
                    doc_count: 0,
                    sum_len: 0,
                    pending: Vec::new(),
                    pending_bytes: 0,
                    taken: CoresTaken::default(),
                };
                for (i, p) in puts.iter().enumerate() {
                    let key = DocKey {
                        origin_shard_id: 3,
                        put_seq: i as u64 + 1,
                    };
                    b.add(i as u32, key, p).unwrap();
                }
                assert_eq!(b.runs.len() >= 2, memory < 1 << 30, "{} runs", b.runs.len());
                run(dir.path(), Box::new(b), std::iter::empty()).unwrap();
                let mut files: Vec<_> = std::fs::read_dir(dir.path().join(INDEXES_DIR))
                    .unwrap()
                    .map(|e| {
                        let e = e.unwrap();
                        (e.file_name(), std::fs::read(e.path()).unwrap())
                    })
                    .collect();
                files.sort();
                files
            })
            .collect();
        assert_eq!(
            built[0].len(),
            1,
            "{:?}",
            built[0].iter().map(|f| &f.0).collect::<Vec<_>>()
        );
        assert_eq!(built[0], built[1]);
        assert_eq!(built[0], built[2]);
        assert_eq!(built[0], built[3], "spilled and unspilled");
    }

    /// thoth-ng-uhgc: a text analysis batch that found every indexing core taken at its start
    /// (placing holds them a batch of its own at a time) takes them once given back, between its
    /// chunks, never more than the budget's, and gives them back at its end.
    #[test]
    fn a_text_batch_takes_the_cores_placing_gives_back_between_its_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let cores = Cores::new(2, "test");
        let c = Common {
            cores: Some(cores.clone()),
            ..common(dir.path(), 128)
        };
        let mut b = TextBuild {
            seg: Segment::new(&c, &segment(1 << 30)),
            analyzer: Arc::new(Analyzer::new(&AnalyzerConfig::default())),
            postings: Default::default(),
            runs: Vec::new(),
            doc_count: 0,
            sum_len: 0,
            pending: Vec::new(),
            pending_bytes: 0,
            taken: CoresTaken::default(),
        };
        // About 2 MB pending, one batch of 125 chunks at this share.
        for (i, t) in zipf_texts(2000).into_iter().enumerate() {
            let key = DocKey {
                origin_shard_id: 3,
                put_seq: i as u64 + 1,
            };
            b.add(i as u32, key, &put(Some(Value::Text(t)))).unwrap();
        }
        assert_eq!(b.taken, CoresTaken::default(), "not analysed yet");
        let placing = cores.try_take_up_to(2);
        std::thread::scope(|s| {
            s.spawn(|| {
                // Given back once the batch has added a chunk's terms, analysed on its own thread.
                while c.metrics.peak.load(Ordering::Relaxed) == 0 {
                    std::thread::yield_now();
                }
                drop(placing);
            });
            b.analyse().unwrap();
        });
        let t = b.taken;
        assert_eq!(
            (t.analysis_batches, t.analysis_asked, t.analysis_got),
            (1, 3, 2),
            "{t:?}"
        );
        assert!(t.analysis_worker_chunks > 0, "{t:?}");
        assert_eq!(cores.try_take_up_to(3).len(), 2, "all given back");
    }

    #[test]
    fn a_text_builds_analysis_batch_counts_toward_its_memory() {
        // 400 distinct terms, analysed into about 16 KB, held while they become entries.
        let text = (0..400)
            .map(|i| format!("t{i}"))
            .collect::<Vec<_>>()
            .join(" ");
        let dir = tempfile::tempdir().unwrap();
        let c = common(dir.path(), 128);
        let mut b = TextBuild {
            seg: Segment::new(&c, &segment(1 << 20)),
            analyzer: Arc::new(Analyzer::new(&AnalyzerConfig::default())),
            postings: Default::default(),
            runs: Vec::new(),
            doc_count: 0,
            sum_len: 0,
            pending: Vec::new(),
            pending_bytes: 0,
            taken: CoresTaken::default(),
        };
        let key = DocKey {
            origin_shard_id: 3,
            put_seq: 1,
        };
        b.add(0, key, &put(Some(Value::Text(text)))).unwrap();
        b.analyse().unwrap();
        let peak = c.metrics.peak.load(Ordering::Relaxed);
        assert!(
            peak > b.seg.held + 15_000,
            "{peak} B at most, {} B held",
            b.seg.held
        );
    }

    /// A text build's own thread without analysis: adding analysed documents' terms, then the
    /// finish merging the runs, at a 13 MiB share: `cargo test --release -p thoth-engine --lib
    /// text_terms_and_finish_throughput -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn text_terms_and_finish_throughput() {
        let analyzer = Analyzer::new(&AnalyzerConfig::default());
        let docs: Vec<Analysed> = zipf_texts(200_000)
            .iter()
            .enumerate()
            .map(|(i, t)| {
                let (tf, len) = analyzer.term_frequencies([t.as_str()]);
                (i as u32, tf.into_iter().collect(), len)
            })
            .collect();
        for _ in 0..5 {
            let dir = tempfile::tempdir().unwrap();
            RealFs
                .create_dir_all(&dir.path().join(INDEXES_DIR))
                .unwrap();
            let c = common(dir.path(), 128);
            let mut b = TextBuild {
                seg: Segment::new(&c, &segment(13 << 20)),
                analyzer: Arc::new(Analyzer::new(&AnalyzerConfig::default())),
                postings: Default::default(),
                runs: Vec::new(),
                doc_count: 0,
                sum_len: 0,
                pending: Vec::new(),
                pending_bytes: 0,
                taken: CoresTaken::default(),
            };
            let docs = docs.clone();
            let started = std::time::Instant::now();
            for doc in docs {
                b.seg.see(doc.0).unwrap();
                b.add_terms(doc).unwrap();
            }
            let added = started.elapsed().as_secs_f64();
            let runs = b.runs.len();
            let started = std::time::Instant::now();
            run(dir.path(), Box::new(b), std::iter::empty()).unwrap();
            let finished = started.elapsed().as_secs_f64();
            println!("add_terms {added:.3}s, finish {finished:.3}s, {runs} runs");
        }
    }

    /// Text build docs/s at a realistic share: `cargo test --release -p thoth-engine --lib
    /// text_build_throughput -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn text_build_throughput() {
        let puts: Vec<Put> = zipf_texts(100_000)
            .into_iter()
            .map(|t| put(Some(Value::Text(t))))
            .collect();
        for threads in [1, 2, 4] {
            let dir = tempfile::tempdir().unwrap();
            let builder = TextBuilder {
                common: Common {
                    cores: Some(Cores::new(threads - 1, "test")),
                    ..common(dir.path(), 128)
                },
                analyzer: Arc::new(Analyzer::new(&AnalyzerConfig::default())),
            };
            let build = builder.begin(&segment(15 << 20)).unwrap();
            let started = std::time::Instant::now();
            run(dir.path(), build, puts.iter().cloned()).unwrap();
            let secs = started.elapsed().as_secs_f64();
            println!(
                "text build, {threads} threads: {:.0} docs/s",
                100_000.0 / secs
            );
        }
    }

    #[test]
    fn text_builds_want_a_thread_of_their_own_and_filter_builds_do_not() {
        let dir = tempfile::tempdir().unwrap();
        let text = TextBuilder {
            common: common(dir.path(), 128),
            analyzer: Arc::new(Analyzer::new(&AnalyzerConfig::default())),
        };
        assert_eq!(text.begin(&segment(1 << 20)).unwrap().thread_rank(), 2);
        let filter = FilterBuilder(common(dir.path(), 128));
        assert_eq!(filter.begin(&segment(1 << 20)).unwrap().thread_rank(), 0);
    }

    #[test]
    fn a_values_bitmap_counts_toward_the_finish() {
        // One value in every other one of 8000 documents: an 8 KB bitmap, held whole and once
        // more encoded, beside 16 KB of entries.
        let puts = || (0..8000).map(|i| put((i % 2 == 0).then(|| Value::Text("red".into()))));
        for (memory, ok) in [(34_000, false), (100_000, true)] {
            let dir = tempfile::tempdir().unwrap();
            let builder = FilterBuilder(common(dir.path(), 128));
            let build = builder.begin(&segment(memory)).unwrap();
            let r = run(dir.path(), build, puts());
            assert_eq!(r.is_ok(), ok, "{memory} B: {r:?}");
        }
    }

    /// A filter build's values, both kinds: 61 text values and 600 numbers in 6000 documents.
    fn mixed_values() -> impl Iterator<Item = Put> {
        (0..6000u32).map(|i| {
            put(Some(if i % 10 != 1 {
                Value::Text(format!("v{}", i % 61))
            } else {
                Value::Integer((i * 7919 % 1000).into())
            }))
        })
    }

    /// Small lexicon pages and numeric blocks, so the writers stay small beside a tiny share.
    fn small_writers(c: Common) -> Common {
        Common {
            config: TextIndexConfig {
                lexicon_page_bytes: 256,
                numeric_block_entries: 32,
                ..c.config
            },
            ..c
        }
    }

    /// The files under `indexes/`, by name.
    fn indexes(root: &std::path::Path) -> Vec<(std::ffi::OsString, Vec<u8>)> {
        let mut files: Vec<_> = std::fs::read_dir(root.join(INDEXES_DIR))
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (e.file_name(), std::fs::read(e.path()).unwrap())
            })
            .collect();
        files.sort();
        files
    }

    #[test]
    fn finishes_merge_too_many_runs_in_passes_to_the_files_one_pass_writes() {
        // 8 KiB: over a hundred runs of each kind, more than one pass's 30 pieces of 64 B in a
        // quarter of the share. A text build of 151 terms, each in at most 120 documents.
        let texts =
            || (0..6000).map(|i| put(Some(Value::Text(format!("w{} v{}", i % 50, i % 101)))));
        for kind in ["filter", "text"] {
            let mut built = Vec::new();
            for memory in [1 << 30, 8192] {
                let dir = tempfile::tempdir().unwrap();
                let telemetry = crate::telemetry::Telemetry::new();
                let common = telemetry.in_scope(|| small_writers(common(dir.path(), 16)));
                let (builder, puts): (Arc<dyn SegmentIndexBuilder>, Box<dyn Iterator<Item = Put>>) =
                    match kind {
                        "filter" => (Arc::new(FilterBuilder(common)), Box::new(mixed_values())),
                        _ => {
                            let analyzer = Arc::new(Analyzer::new(&AnalyzerConfig::default()));
                            let b = TextBuilder { common, analyzer };
                            (Arc::new(b), Box::new(texts()))
                        }
                    };
                let build = builder.begin(&segment(memory)).unwrap();
                run(dir.path(), build, puts).unwrap();
                let snap = telemetry.snapshot();
                let passes = snap.counter(super::super::metric_names::INDEX_MERGE_PASSES, &[]);
                assert_eq!(passes.unwrap() > 0, memory == 8192, "{kind} {memory} B");
                let files = indexes(dir.path());
                assert!(
                    files
                        .iter()
                        .all(|(n, _)| !n.to_string_lossy().ends_with(".tmp")),
                    "{kind}: spill left behind"
                );
                built.push(files);
            }
            assert!(!built[0].is_empty());
            assert_eq!(built[0], built[1], "{kind}: passes change no byte");
        }
    }

    /// A Put of more values than half the share holds spills mid-Put; its values, repeats
    /// included, come back as one build holding it whole writes them (thoth-ng-ds2.71).
    #[test]
    fn a_put_split_across_spills_writes_the_files_one_run_writes() {
        let large = || {
            let values = (0..20_000i64).map(|i| match i % 3 {
                0 => Value::Integer((i % 5000).into()),
                1 => Value::Text(format!("v{}", i % 7000)),
                _ => Value::Float((i % 4000) as f64 / 2.0),
            });
            put(Some(Value::Array(values.collect())))
        };
        // Small Puts on either side, one value of the large one among theirs.
        let puts = || {
            let small = |i: i64| put(Some(Value::Integer((i * 7).into())));
            (0..50)
                .map(small)
                .chain([large()])
                .chain((50..100).map(small))
        };
        let mut built = Vec::new();
        for memory in [1 << 30, 64 << 10] {
            let dir = tempfile::tempdir().unwrap();
            let telemetry = crate::telemetry::Telemetry::new();
            let common = telemetry.in_scope(|| small_writers(common(dir.path(), 16)));
            let build = FilterBuilder(common).begin(&segment(memory)).unwrap();
            run(dir.path(), build, puts()).unwrap();
            let snap = telemetry.snapshot();
            let runs = snap.counter(super::super::metric_names::INDEX_SPILL_RUNS, &[]);
            assert_eq!(
                runs.unwrap_or(0) > 4,
                memory < 1 << 30,
                "{memory} B: {runs:?}"
            );
            built.push(indexes(dir.path()));
        }
        assert!(!built[0].is_empty());
        assert_eq!(built[0], built[1], "spilling mid-Put changes no byte");
    }

    /// A document of more distinct terms than an analysis may count at once is added a slice
    /// of its terms at a time, spilling mid-document, to the files one count writes. Before
    /// ds2.71 its counts were held whole, uncharged, and its postings pushed before any spill:
    /// over the share on every retry.
    #[test]
    fn a_document_of_too_many_distinct_terms_is_added_in_slices_to_the_same_files() {
        let doc = |n: usize| {
            (0..n)
                .map(|i| format!("t{i}"))
                .collect::<Vec<_>>()
                .join(" ")
        };
        let puts = || {
            let small = (0..40).map(|i| put(Some(Value::Text(format!("t{i} w{i}")))));
            let large = put(Some(Value::Array(vec![
                Value::Text(doc(10_000)),
                Value::Integer(7.into()),
                Value::Text(doc(20_000)),
            ])));
            small.clone().chain([large]).chain(small)
        };
        let mut built = Vec::new();
        for memory in [1 << 30, 2 << 20] {
            let dir = tempfile::tempdir().unwrap();
            let telemetry = crate::telemetry::Telemetry::new();
            let common = telemetry.in_scope(|| small_writers(common(dir.path(), 16)));
            let analyzer = Arc::new(Analyzer::new(&AnalyzerConfig::default()));
            let build = TextBuilder { common, analyzer }.begin(&segment(memory));
            run(dir.path(), build.unwrap(), puts()).unwrap();
            let snap = telemetry.snapshot();
            let runs = snap.counter(super::super::metric_names::INDEX_SPILL_RUNS, &[]);
            assert_eq!(
                runs.unwrap_or(0) > 2,
                memory < 1 << 30,
                "{memory} B: {runs:?}"
            );
            built.push(indexes(dir.path()));
        }
        assert!(!built[0].is_empty());
        assert_eq!(built[0], built[1], "slices and spills change no byte");
    }

    #[test]
    fn a_share_too_small_for_two_runs_pieces_fails_without_a_pass() {
        let dir = tempfile::tempdir().unwrap();
        RealFs
            .create_dir_all(&dir.path().join(INDEXES_DIR))
            .unwrap();
        let mut seg = Segment::new(&common(dir.path(), 128), &segment(1000));
        // Two runs' pieces and the output's (4 x 64 B) beside 800 B of entries outgrow 1000 B.
        seg.held = 800;
        let mut runs = vec![(0, 0); 10];
        let e = seg
            .narrow(&mut runs, |_, _, _, _| panic!("no pass can run"))
            .unwrap_err();
        // Over budget, so the worker can tell it from a transient failure (thoth-ng-3uv).
        assert!(
            matches!(e, IndexBuildError::OverBudget { budget: 1000, .. }),
            "{e}"
        );
        assert_eq!(runs.len(), 10);
        seg.held = 700;
        let mut merged = 0;
        seg.narrow(&mut runs, |_, _, _, _| {
            merged += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(
            (merged, runs.len()),
            (8, 2),
            "two at a time: 10 -> 5 -> 3 -> 2"
        );
    }

    #[test]
    fn a_failed_merge_pass_leaves_no_spill_behind() {
        use crate::fs::{FaultFs, OpKind};
        // 8 KiB merges in passes: an append failing in the first pass fails the finish, and
        // the spill file, its runs and the pass's own, goes with the build.
        let dir = tempfile::tempdir().unwrap();
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        let c = Common {
            files: DerivedFiles {
                fs: fault.clone(),
                ..common(dir.path(), 16).files
            },
            ..small_writers(common(dir.path(), 16))
        };
        let mut build = FilterBuilder(c).begin(&segment(8192)).unwrap();
        RealFs
            .create_dir_all(&dir.path().join(INDEXES_DIR))
            .unwrap();
        for (i, p) in mixed_values().enumerate() {
            let key = DocKey {
                origin_shard_id: 3,
                put_seq: i as u64 + 1,
            };
            build.add(i as u32, key, &p).unwrap();
        }
        // The finish's first append is the first pass's first flush: fail the second.
        fault.fail_at(OpKind::Append, fault.op_count(OpKind::Append) + 2);
        let e = run(dir.path(), build, std::iter::empty()).unwrap_err();
        assert!(matches!(e, IndexBuildError::Fs(_)), "{e}");
        assert!(indexes(dir.path()).is_empty(), "{:?}", indexes(dir.path()));
    }
}
