//! One Segment's IVF lists, built within the build's memory. Entries arrive in ordinal order,
//! so every list's entries are ascending in each spilled run and across runs: the file is each
//! list's pieces from run 1, run 2, ..., then from memory, copied without a merge. Runs are
//! appended to one spill file per build. A merge's lists are its inputs' lists concatenated,
//! list by list, their ordinals remapped ([`merge`]).
use super::{canonical_rows, errors, lists_suffix, Definition, SKIPPED};
use crate::cores::Core;
use crate::derived::{
    IndexBuildError, IndexOutput, Remap, Reservation, SegmentBuild, SegmentIndexBuild,
};
use crate::fs::{FsError, FsFile};
use crate::manifest::{SegmentInfo, INDEXES_DIR};
use std::sync::Arc;
use thoth_format::{Codebook, DocKey, EntryShape, FileHeader, IvfListsWriter, Put};

/// A Vector definition's lists: one entry per document, its one row.
const SHAPE: EntryShape = EntryShape::Single;

/// A run of entries in the spill file, grouped by list.
struct Run {
    offset: u64,
    /// Entries per list.
    counts: Vec<u32>,
}

/// The build's spill file and the runs in it.
struct Spill {
    rel: String,
    file: Box<dyn FsFile>,
    len: u64,
    runs: Vec<Run>,
}

pub(super) struct IvfBuild {
    index: Arc<Definition>,
    codebook: Arc<Codebook>,
    segment: SegmentBuild,
    /// Entries (key | code) per list held in memory.
    lists: Vec<Vec<u8>>,
    /// Capacity of `lists` plus the runs' counts: spilled once it reaches half the build's
    /// memory.
    held: usize,
    spill: Option<Spill>,
    /// Vectors waiting for their lists and codes, `dims` floats each, and their keys: placed
    /// a batch at a time, on every indexing core free then ([`IvfBuild::place`]).
    pending: Vec<f32>,
    keys: Vec<(u32, u16)>,
    /// The row a Put's f16 vector widens into before it is prepared, reused.
    row: Vec<f32>,
    /// A new Segment's vectors' summed errors and count, reported to the drift estimate once
    /// the file is written; `None` for a refresh or merge (ADR 0015).
    measured: Option<([f64; 2], u64)>,
    /// A refresh's or merge's further placing threads' indexing cores and pool bytes, held
    /// from batch to batch as a lagging step's build threads hold theirs (R5) and given back
    /// once anything queues on the pool ([`IvfBuild::helpers`]).
    helpers: Vec<(Core, Reservation)>,
}

/// Fewest vectors a placing thread takes: below, a thread costs more than it saves.
const PER_THREAD: usize = 64;

fn failed(e: impl std::fmt::Display) -> IndexBuildError {
    IndexBuildError::Failed(e.to_string())
}

impl IvfBuild {
    pub fn new(
        index: Arc<Definition>,
        codebook: Arc<Codebook>,
        segment: &SegmentBuild,
        fresh: bool,
    ) -> Self {
        Self {
            lists: vec![Vec::new(); codebook.nlist() as usize],
            index,
            codebook,
            segment: segment.clone(),
            held: 0,
            spill: None,
            pending: Vec::new(),
            keys: Vec::new(),
            row: Vec::new(),
            measured: fresh.then_some(([0.0; 2], 0)),
            helpers: Vec::new(),
        }
    }

    /// A refresh's or merge's placing threads beyond its own (`want` at most), each holding an
    /// indexing core and, from the index-build pool, what its run of a batch holds, from batch
    /// to batch: a refresh beside the builds found no core free at most of its batches under
    /// ingest, as the builds' threads took each one freed, and rebuilt a 2.5M-key Segment on
    /// one thread in 240 s (thoth-ng-r10). They go back, all of them, once anything is queued
    /// on the pool (a training, or another Shard's worker), as a lagging step's build threads
    /// do between Packs; one is taken only while a whole worker share stays free for the
    /// steps. Not a whole share each: a run's lists and codes are ~70 bytes a vector, and a
    /// share held per helper through a settle-time refresh lifted the pool's floor past the
    /// soak's growth gate. A new Segment's build takes none: its step's threads hold the shares.
    fn helpers(&mut self, want: usize) {
        let shared = self.index.files.shared.upgrade();
        let Some(shared) = shared.filter(|_| self.measured.is_none()) else {
            return;
        };
        let pool = &shared.engine.index_build;
        if pool.waiting() > 0 {
            self.helpers.clear();
            return;
        }
        let share = self.index.config.memory.index_build_worker_bytes;
        // Its run's lists and codes: at most the whole batch.
        let run = (self.batch() * (4 + self.codebook.code_len())) as u64;
        self.helpers.truncate(want);
        while self.helpers.len() < want {
            let Some(core) = shared.engine.indexing.try_take() else {
                return;
            };
            let Some(held) = pool.try_reserve(run) else {
                return;
            };
            if pool.try_reserve(share).is_none() {
                return;
            }
            self.helpers.push((core, held));
        }
    }

    /// Vectors per batch: an eighth of the build's memory, beside the half the lists may hold
    /// and the quarter the file's assembly reads through.
    fn batch(&self) -> usize {
        let per = 4 * self.codebook.dims() as usize + 8;
        (self.segment.memory_bytes as usize / 8 / per).max(1)
    }

    /// Assigns and quantizes the pending vectors, split over this thread, its helpers (a
    /// refresh's or merge's) and every indexing core free now, then appends them to their lists
    /// in arrival order: the lists are the ones a vector-at-a-time build writes. At 2,048 lists a vector costs ~0.1 ms, so a
    /// retrain's refresh of 5M vectors on one thread took 12 minutes (thoth-ng-oc5).
    fn place(&mut self) -> Result<(), IndexBuildError> {
        let n = self.keys.len();
        if n == 0 {
            return Ok(());
        }
        let want = (n / PER_THREAD).saturating_sub(1);
        self.helpers(want);
        let shared = self.index.files.shared.upgrade();
        let cores = shared.as_ref().map_or_else(Vec::new, |s| {
            (s.engine.indexing).try_take_up_to(want - self.helpers.len())
        });
        let threads = 1 + self.helpers.len() + cores.len();
        let measure = self.measured.is_some();
        let placed = place_on(&self.codebook, &self.pending, threads, measure);
        drop(cores);
        if let Some((sums, count)) = &mut self.measured {
            for (_, _, e) in &placed {
                *sums = [sums[0] + e[0], sums[1] + e[1]];
            }
            *count += n as u64;
        }
        let code_len = self.codebook.code_len();
        let keys = std::mem::take(&mut self.keys);
        let lists = placed.iter().flat_map(|(l, _, _)| l);
        let codes = placed.iter().flat_map(|(_, c, _)| c.chunks_exact(code_len));
        for ((&(ordinal, row), &l), code) in keys.iter().zip(lists).zip(codes) {
            let list = &mut self.lists[l as usize];
            let before = list.capacity();
            SHAPE.push_key(list, ordinal, row);
            list.extend_from_slice(code);
            self.held += list.capacity() - before;
            if self.held as u64 >= self.segment.memory_bytes / 2 {
                self.spill()?;
            }
        }
        self.keys = keys;
        self.keys.clear();
        self.pending.clear();
        Ok(())
    }

    fn entry_len(&self) -> usize {
        SHAPE.key_len() + self.codebook.code_len()
    }

    fn piece_bytes(&self) -> usize {
        piece_bytes(&self.segment, self.entry_len())
    }

    fn counts_bytes(&self) -> usize {
        self.spill
            .as_ref()
            .map_or(0, |s| s.runs.iter().map(|r| 4 * r.counts.capacity()).sum())
    }

    #[cfg(test)]
    fn runs(&self) -> usize {
        self.spill.as_ref().map_or(0, |s| s.runs.len())
    }

    fn spill(&mut self) -> Result<(), IndexBuildError> {
        let files = &self.index.files;
        if self.spill.is_none() {
            let rel = format!(
                "{INDEXES_DIR}/d{}-s{:06}-ivf-spill.tmp",
                self.index.def.definition_id, self.segment.segment_id
            );
            let path = files.root.join(&rel);
            // A build whose cleanup did not finish may have left it.
            match files.fs.remove(&path) {
                Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
                other => other?,
            }
            let file = files.fs.create(&path)?;
            self.spill = Some(Spill {
                rel,
                file,
                len: 0,
                runs: Vec::new(),
            });
        }
        let entry_len = self.entry_len();
        let spill = self.spill.as_mut().expect("created above");
        let mut counts = Vec::with_capacity(self.lists.len());
        let offset = spill.len;
        for l in &mut self.lists {
            counts.push((l.len() / entry_len) as u32);
            spill.file.append(l)?;
            spill.len += l.len() as u64;
            *l = Vec::new();
        }
        spill.runs.push(Run { offset, counts });
        self.held = self.counts_bytes();
        // The runs' counts stay in memory: once they alone fill half the share, every entry
        // would spill a run of its own.
        let budget = self.segment.memory_bytes / 2;
        if self.held as u64 >= budget {
            return Err(IndexBuildError::OverBudget {
                needed: self.held as u64,
                budget,
            });
        }
        Ok(())
    }
}

/// The lists and codes of `pending`'s vectors, in runs of about equal length, one per
/// thread: the calling one and `threads - 1` others; with `measure`, each run's summed
/// [`errors`] too (two distances per vector beside the ~256 per subspace that coding takes).
type Placed = (Vec<u32>, Vec<u8>, [f64; 2]);

fn place_on(cb: &Codebook, pending: &[f32], threads: usize, measure: bool) -> Vec<Placed> {
    let dims = cb.dims() as usize;
    let rows = (pending.len() / dims).div_ceil(threads.max(1)).max(1) * dims;
    let place = |v: &[f32]| {
        let mut out = (Vec::with_capacity(v.len() / dims), Vec::new(), [0f64; 2]);
        cb.assign_batch(v, &mut out.0);
        v.chunks_exact(dims)
            .for_each(|v| cb.quantize(v, &mut out.1));
        if measure {
            let codes = out.1.chunks_exact(cb.code_len());
            for ((v, &l), code) in v.chunks_exact(dims).zip(&out.0).zip(codes) {
                let e = errors(cb, v, l, code);
                out.2 = [out.2[0] + e[0], out.2[1] + e[1]];
            }
        }
        out
    };
    std::thread::scope(|scope| {
        let mut runs = pending.chunks(rows);
        let mine = runs.next().map(place);
        let theirs: Vec<_> = runs
            .map(|run| {
                std::thread::Builder::new()
                    .name("thoth-derived".into())
                    .spawn_scoped(scope, move || place(run))
                    .expect("spawn an IVF placing thread")
            })
            .collect();
        mine.into_iter()
            .chain(theirs.into_iter().map(|t| {
                t.join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            }))
            .collect()
    })
}

/// Bytes copied per read when assembling the file: with the output buffer, at most a quarter
/// of the build's memory, beside the half the in-memory lists may hold.
fn piece_bytes(segment: &SegmentBuild, entry_len: usize) -> usize {
    let entries = (segment.memory_bytes as usize / 8) / entry_len;
    entries.max(1) * entry_len
}

/// Writes the merged Segment's lists of `codebook` from its inputs' lists of it: each list is
/// the inputs' entries of it in input order, ordinals remapped and dead ones left out, so the
/// file is the one a build over the merged Rowset writes, with no vector read, assigned or
/// quantized again. Each input list is read in pieces and checked against its CRC. Entries
/// keep their key's row and their entry shape, which every input must share.
pub(super) fn merge(
    index: &Definition,
    codebook: &Codebook,
    segment: &SegmentBuild,
    inputs: &[(&SegmentInfo, &str, &Remap)],
    out: &mut IndexOutput<'_>,
) -> Result<(), IndexBuildError> {
    let opened = inputs
        .iter()
        .map(|&(s, rel, remap)| {
            let (file, dir, path) =
                super::search::open_lists(index, s, rel, codebook, remap.len().into())
                    .map_err(failed)?;
            Ok((file, dir, path, remap))
        })
        .collect::<Result<Vec<_>, IndexBuildError>>()?;
    let shape = opened.first().map_or(SHAPE, |o| o.1.footer.entry_shape);
    if opened.iter().any(|o| o.1.footer.entry_shape != shape) {
        return Err(failed("merging IVF lists of different entry shapes"));
    }
    let header = FileHeader {
        first_seq: segment.first_seq,
        ..index.shard_header
    };
    let mut writer = IvfListsWriter::new(
        header,
        index.def.field_id,
        codebook.dims(),
        codebook.subquantizers() as u16,
        shape,
        codebook.version(),
        codebook.crc(),
        segment.rowset_id,
        codebook.nlist(),
    )
    .map_err(failed)?;
    let (_, mut file) = out.create(&lists_suffix(codebook.version())[1..])?;
    file.append(&writer.header_bytes())?;
    let entry_len = shape.key_len() + codebook.code_len();
    let piece = piece_bytes(segment, entry_len);
    let (mut read, mut kept, mut written) = (Vec::new(), Vec::new(), Vec::new());
    for list in 0..codebook.nlist() {
        for (f, dir, path, remap) in &opened {
            let (mut offset, mut left) = dir.list_span(list);
            let mut crc = 0;
            while left > 0 {
                let n = left.min(piece);
                read.resize(n, 0);
                f.read_at(offset, &mut read)?;
                crc = crc32c::crc32c_append(crc, &read);
                for e in read.chunks_exact(entry_len) {
                    let o = u32::from_le_bytes(e[..4].try_into().expect("4 bytes"));
                    match remap.get(o) {
                        Some(merged) => {
                            kept.extend_from_slice(&merged.to_le_bytes());
                            kept.extend_from_slice(&e[4..]);
                        }
                        None if o < remap.len() => {}
                        None => {
                            return Err(failed(format!(
                                "{}: ordinal {o} beyond its Rowset",
                                path.display()
                            )))
                        }
                    }
                }
                writer.push(list, &kept, &mut written).map_err(failed)?;
                file.append(&written)?;
                kept.clear();
                written.clear();
                (offset, left) = (offset + n as u64, left - n);
            }
            if crc != dir.list_crc(list) {
                return Err(failed(format!(
                    "{}: IVF list {list} fails its CRC",
                    path.display()
                )));
            }
        }
    }
    file.append(&writer.finish())?;
    file.finish()
}

impl SegmentIndexBuild for IvfBuild {
    fn add(&mut self, ordinal: u32, _doc_key: DocKey, put: &Put) -> Result<(), IndexBuildError> {
        let def = &self.index.def;
        for (row, v) in canonical_rows(&put.vectors, def, SKIPPED, &mut self.row).enumerate() {
            self.pending.extend_from_slice(&v);
            self.keys.push((ordinal, row as u16));
        }
        if self.keys.len() >= self.batch() {
            self.place()?;
        }
        Ok(())
    }

    /// Inline (the default rank 0). Its own thread used ~0.2 of the core it held for the whole
    /// Segment, and that core was the text analysis helpers': Linux 10M no-reads at 6 indexing
    /// cores, settle 317 -> 350 s, ingest 553 -> 644 s (thoth-ng-vef).
    fn thread_rank(&self) -> u8 {
        0
    }

    fn finish(mut self: Box<Self>, out: &mut IndexOutput<'_>) -> Result<(), IndexBuildError> {
        self.place()?;
        (self.pending, self.keys) = (Vec::new(), Vec::new());
        // Writing the file places nothing.
        self.helpers.clear();
        let cb = &self.codebook;
        let header = FileHeader {
            first_seq: self.segment.first_seq,
            ..self.index.shard_header
        };
        let mut writer = IvfListsWriter::new(
            header,
            self.index.def.field_id,
            cb.dims(),
            cb.subquantizers() as u16,
            SHAPE,
            cb.version(),
            cb.crc(),
            self.segment.rowset_id,
            cb.nlist(),
        )
        .map_err(failed)?;
        let (_, mut file) = out.create(&lists_suffix(cb.version())[1..])?;
        file.append(&writer.header_bytes())?;
        let (entry_len, piece) = (self.entry_len(), self.piece_bytes());
        let empty = Vec::new();
        let (spill, runs) = match &self.spill {
            Some(s) => (Some(&s.file), &s.runs),
            None => (None, &empty),
        };
        let mut offsets: Vec<u64> = runs.iter().map(|r| r.offset).collect();
        let (mut read, mut written) = (Vec::new(), Vec::new());
        for list in 0..cb.nlist() {
            for (run, offset) in runs.iter().zip(&mut offsets) {
                let mut left = run.counts[list as usize] as usize * entry_len;
                while left > 0 {
                    let n = left.min(piece);
                    read.resize(n, 0);
                    spill
                        .expect("runs live in the spill file")
                        .read_at(*offset, &mut read)?;
                    writer.push(list, &read, &mut written).map_err(failed)?;
                    file.append(&written)?;
                    written.clear();
                    (*offset, left) = (*offset + n as u64, left - n);
                }
            }
            for p in self.lists[list as usize].chunks(piece) {
                writer.push(list, p, &mut written).map_err(failed)?;
                file.append(&written)?;
                written.clear();
            }
            self.lists[list as usize] = Vec::new();
        }
        file.append(&writer.finish())?;
        file.finish()?;
        // Before publication: a build that fails to publish and runs again counts twice, which
        // only weighs its vectors double in the estimate's mean (ADR 0015).
        if let Some((sums, n)) = self.measured.filter(|(_, n)| *n > 0) {
            let config = &self.index.config.vector;
            self.index.group.measured(&self.codebook, sums, n, config);
        }
        Ok(())
    }
}

impl Drop for IvfBuild {
    fn drop(&mut self) {
        // Best effort: whatever stays behind is removed when the next Deriver starts.
        if let Some(s) = &self.spill {
            match self
                .index
                .files
                .fs
                .remove(&self.index.files.root.join(&s.rel))
            {
                Ok(()) | Err(FsError::Crashed) => {}
                Err(error) => tracing::warn!(%error, rel = s.rel, "removing an IVF spill failed"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::EngineConfig;
    use crate::derived::{DerivedFiles, Staging};
    use crate::fs::{Fs, RealFs};
    use crate::log::read::Caches;
    use crate::log::ShardIdentity;
    use crate::manifest::ManifestStore;
    use crate::vector::VectorDefinition;
    use std::sync::Mutex;
    use thoth_format::{InlineVector, IvfDirectory, Metric, PayloadEncoding};

    const IDENTITY: ShardIdentity = ShardIdentity {
        tenant_id: 1,
        collection_id: 2,
        shard_id: 3,
    };

    /// Builds lists over the same entries with `memory_bytes`, returns the file, the runs
    /// spilled and what is left in `indexes/` once the build is gone, besides the staged file.
    /// A leftover spill file from an unfinished cleanup is in the way.
    fn build(root: &std::path::Path, memory_bytes: u64) -> (Vec<u8>, usize, Vec<String>) {
        let fs: Arc<dyn Fs> = Arc::new(RealFs);
        fs.create_dir_all(&root.join(INDEXES_DIR)).unwrap();
        std::fs::write(
            root.join(INDEXES_DIR).join("d5-s000004-ivf-spill.tmp"),
            b"junk",
        )
        .unwrap();
        let shard_header = FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 3,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        };
        let header = FileHeader {
            origin_shard_id: 0,
            ..shard_header
        };
        let codebook = Arc::new(
            Codebook::new(
                header,
                9,
                1,
                2,
                vec![0.0, 0.0, 10.0, 0.0, 0.0, 10.0, 10.0, 10.0],
                vec![0.0, 0.0],
                vec![0.05, 0.05],
            )
            .unwrap(),
        );
        let store = Arc::new(ManifestStore::open(Arc::clone(&fs), root, IDENTITY).unwrap());
        let d = Arc::new(Definition {
            def: VectorDefinition {
                definition_id: 5,
                field_id: 9,
                dims: 2,
                metric: Metric::L2,
            },
            files: DerivedFiles {
                fs: Arc::clone(&fs),
                root: root.to_owned(),
                read_chunk: 4096,
                shared: std::sync::Weak::new(),
            },
            store: Arc::clone(&store),
            shard_header,
            config: EngineConfig::default(),
            caches: Arc::new(Caches::new(&EngineConfig::default())),
            tag: 0,
            install: Arc::default(),
            rowsets: Mutex::default(),
            group: Arc::new(crate::vector::trainer::Group::new(::metrics::Gauge::noop())),
        });
        let segment = SegmentBuild {
            segment_id: 4,
            rowset_id: 4,
            first_seq: 10,
            last_seq: 900,
            tier: 0,
            memory_bytes,
        };
        let mut b = Box::new(IvfBuild::new(Arc::clone(&d), codebook, &segment, true));
        for i in 0..300u32 {
            let x = (i * 7 % 13) as f32;
            let values = match i % 5 {
                4 => vec![x; 3], // other dimensions: skipped
                _ => vec![x, (i * 3 % 11) as f32],
            };
            let put = Put {
                pk: vec![],
                vectors: vec![InlineVector::f32(9, values)],
                payload_encoding: PayloadEncoding::Cbor,
                payload: vec![0xa0],
            };
            let key = DocKey {
                origin_shard_id: 3,
                put_seq: 10 + u64::from(i),
            };
            b.add(i, key, &put).unwrap();
        }
        let runs = b.runs();
        let mut staging = Staging::new(Arc::clone(&fs), root.to_owned(), store);
        let mut out = IndexOutput {
            staging: &mut staging,
            prefix: "d5-s000004".into(),
            files: Vec::new(),
        };
        b.finish(&mut out).unwrap();
        let rel = out.files.pop().unwrap();
        let bytes = std::fs::read(root.join(format!("{rel}.tmp"))).unwrap();
        let left = fs
            .list(&root.join(INDEXES_DIR))
            .unwrap()
            .into_iter()
            .filter(|n| !rel.ends_with(n.trim_end_matches(".tmp")))
            .collect();
        (bytes, runs, left)
    }

    #[test]
    fn a_build_that_spills_runs_writes_the_file_an_unspilled_one_writes() {
        let dir = tempfile::tempdir().unwrap();
        let (whole, none, _) = build(&dir.path().join("a"), 1 << 30);
        let (spilled, runs, left) = build(&dir.path().join("b"), 512);
        assert_eq!(none, 0);
        assert!(runs > 3, "a 512-byte share spills several runs: {runs}");
        assert_eq!(spilled, whole);
        assert!(left.is_empty(), "spill runs left behind: {left:?}");
        let d = IvfDirectory::decode_file(&whole).unwrap();
        assert_eq!(
            d.footer.entry_count, 240,
            "the 60 vectors of other dims are skipped"
        );
        let mut total = 0;
        for l in 0..d.footer.nlist {
            let (offset, len) = d.list_span(l);
            let list = d
                .decode_list(l, &whole[offset as usize..offset as usize + len])
                .unwrap();
            total += list.len();
        }
        assert_eq!(total, 240);
    }

    #[test]
    fn vectors_placed_on_several_threads_get_the_lists_and_codes_of_one() {
        let header = FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 0,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        };
        let (dims, nlist) = (8usize, 1024usize);
        let mut x = 7u64;
        let mut next = move || {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (x >> 40) as f32 / (1u64 << 24) as f32 - 0.5
        };
        let centroids: Vec<f32> = (0..nlist * dims).map(|_| next()).collect();
        let pq = thoth_format::Pq::new(dims, 4, (0..256 * dims).map(|_| next()).collect());
        // 1,024 lists: assignment goes through groups too.
        let cb = Codebook::new_pq(header, 9, 1, dims as u32, centroids, pq.unwrap()).unwrap();
        let pending: Vec<f32> = (0..1001 * dims).map(|_| next()).collect();
        let flat = |threads| {
            let placed = place_on(&cb, &pending, threads, true);
            let lists: Vec<u32> = placed.iter().flat_map(|p| p.0.clone()).collect();
            let codes: Vec<u8> = placed.iter().flat_map(|p| p.1.clone()).collect();
            (placed.len(), lists, codes)
        };
        let (runs, lists, codes) = flat(1);
        assert_eq!((runs, lists.len(), codes.len()), (1, 1001, 1001 * 4));
        for threads in [2, 3, 7] {
            let (runs, l, c) = flat(threads);
            assert_eq!(runs, threads);
            assert!(l == lists && c == codes, "{threads} threads");
        }
    }

    #[test]
    fn spill_counts_filling_half_the_share_fail_the_build_as_over_budget() {
        let dir = tempfile::tempdir().unwrap();
        let fs: Arc<dyn Fs> = Arc::new(RealFs);
        let root = dir.path();
        fs.create_dir_all(&root.join(INDEXES_DIR)).unwrap();
        let header = FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 0,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        };
        // 1,024 lists: each run's counts take 4 KiB, against a 16 KiB share.
        let nlist = 1024;
        let codebook = Arc::new(
            Codebook::new(
                header,
                9,
                1,
                1,
                (0..nlist).map(|i| i as f32).collect(),
                vec![0.0],
                vec![4.0],
            )
            .unwrap(),
        );
        let store = Arc::new(ManifestStore::open(Arc::clone(&fs), root, IDENTITY).unwrap());
        let d = Arc::new(Definition {
            def: VectorDefinition {
                definition_id: 5,
                field_id: 9,
                dims: 1,
                metric: Metric::L2,
            },
            files: DerivedFiles {
                fs: Arc::clone(&fs),
                root: root.to_owned(),
                read_chunk: 4096,
                shared: std::sync::Weak::new(),
            },
            store,
            shard_header: FileHeader {
                origin_shard_id: 3,
                ..header
            },
            config: EngineConfig::default(),
            caches: Arc::new(Caches::new(&EngineConfig::default())),
            tag: 0,
            install: Arc::default(),
            rowsets: Mutex::default(),
            group: Arc::new(crate::vector::trainer::Group::new(::metrics::Gauge::noop())),
        });
        let segment = SegmentBuild {
            segment_id: 4,
            rowset_id: 4,
            first_seq: 10,
            last_seq: 100_000,
            tier: 0,
            memory_bytes: 16 * 1024,
        };
        let mut b = IvfBuild::new(d, codebook, &segment, true);
        let failure = (0..100_000u32).find_map(|i| {
            let put = Put {
                pk: vec![],
                vectors: vec![InlineVector::f32(9, vec![(i % nlist) as f32])],
                payload_encoding: PayloadEncoding::Cbor,
                payload: vec![0xa0],
            };
            let key = DocKey {
                origin_shard_id: 3,
                put_seq: 10 + u64::from(i),
            };
            b.add(i, key, &put).err()
        });
        match failure {
            Some(IndexBuildError::OverBudget { needed, budget }) => {
                assert_eq!(budget, 8 * 1024);
                assert!(needed >= budget);
                // Counts are charged: at most two runs' worth fit beside the entries.
                assert!(b.runs() <= 2, "{} runs", b.runs());
            }
            other => panic!("{other:?}"),
        }
    }
}
