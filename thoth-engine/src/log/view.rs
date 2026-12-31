//! The consistent view one search reads: a manifest pin, whose visibility generation decides
//! what is excluded, and a snapshot of the PK directory taken with it. Every liveness check of
//! a search, and of every clause of one hybrid query, goes through the same view, so a later
//! commit never changes its answer.
use super::cache::{self, allocated, HeapBytes};
use super::{FieldRead, LogError, Revision, Shard, Shared};
use crate::manifest::{DeferredRun, Manifest, Pin, TombstoneRun, TombstoneSet};
use roaring::RoaringTreemap;
use std::sync::{Arc, OnceLock};
use thoth_format::{DocKey, InlineVector};

/// One run file's put_seqs, loaded whole on first use, or the note that they exceed the cache,
/// so each key reads the run instead. A run file is written once and its run_id names no other
/// file of the open Shard, so one entry serves every generation that lists the run.
pub(crate) enum Excluded {
    Set(RoaringTreemap),
    /// A deferred run's `(put_seq, killer)` entries, in put_seq order.
    Killed(Vec<(u64, u64)>),
    TooLarge,
}

impl HeapBytes for Excluded {
    fn heap_bytes(&self) -> u64 {
        match self {
            Excluded::Set(s) => allocated(s.serialized_size()),
            // The capacity, not the length: what the allocator holds.
            Excluded::Killed(e) => allocated(e.capacity() * std::mem::size_of::<(u64, u64)>()),
            Excluded::TooLarge => 0,
        }
    }
}

/// What one visibility generation excludes through some Tombstone sets and deferred runs, for
/// one reader: each run is taken from the Engine's exclusion cache, loaded into it if missing,
/// on the first key inside its bounds, then held. A step that adds a run costs readers that
/// run alone (thoth-ng-6rl: keyed by generation, every step rebuilt every Segment's set).
pub(crate) struct Exclusions {
    header: thoth_format::FileHeader,
    /// An entry with a killer counts while coverage reaches it, wherever its run sits: an
    /// activated run keeps its killers, so a derived rollback below one shows its Revision
    /// again until the Segments re-cover the killer (thoth-ng-rgp).
    coverage: u64,
    /// Every non-empty run and its cache entry once taken.
    runs: Vec<(TombstoneRun, OnceLock<Arc<Excluded>>)>,
}

impl Exclusions {
    pub(crate) fn new(m: &Manifest, sets: &[&TombstoneSet], deferred: &[DeferredRun]) -> Self {
        let runs = sets
            .iter()
            .flat_map(|s| s.files())
            .chain(deferred.iter().map(|d| &d.run))
            .filter(|r| r.count > 0)
            .map(|r| (r.clone(), OnceLock::new()))
            .collect();
        Self {
            header: crate::visibility::run_header(m),
            coverage: m.segment_coverage(),
            runs,
        }
    }

    /// Takes every run's set the cache holds now. A generation's publish drops the sets of the
    /// runs it no longer lists (VG6), so a view pinned just before a consolidation's publish
    /// otherwise loaded the whole old base on its first key (thoth-ng-o1qu.6).
    fn take_cached(&self, shared: &Shared) {
        let cache = &shared.engine.caches.exclusions;
        for (run, held) in &self.runs {
            if let Some(set) = cache.get_ahead(&(shared.cache_tag, run.run_id)) {
                let _ = held.set(set);
            }
        }
    }

    /// Whether the generation excludes `put_seq`, reading `shared`'s run files.
    pub(crate) fn contains(&self, shared: &Shared, put_seq: u64) -> Result<bool, LogError> {
        let runs = crate::visibility::Runs {
            fs: &*shared.fs,
            root: &shared.paths.root,
            header: self.header,
        };
        for (run, held) in &self.runs {
            if put_seq < run.first || put_seq > run.last {
                continue;
            }
            let set = match held.get() {
                Some(set) => set,
                None => {
                    let since = std::time::Instant::now();
                    let loaded = shared.load_run(&runs, run);
                    crate::readers::count_exclusion_ns(since.elapsed().as_nanos() as u64);
                    let loaded = loaded?;
                    held.get_or_init(|| loaded)
                }
            };
            // Killer 0: an entry without one, which always counts.
            let counts = |killer: u64| killer <= self.coverage;
            let hit = match &**set {
                Excluded::Set(s) => s.contains(put_seq),
                Excluded::Killed(e) => e
                    .binary_search_by_key(&put_seq, |e| e.0)
                    .is_ok_and(|i| counts(e[i].1)),
                Excluded::TooLarge => {
                    let mut hit = false;
                    runs.entries(run, put_seq, put_seq, |s, k| {
                        hit |= s == put_seq && counts(k)
                    })?;
                    hit
                }
            };
            if hit {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Every put_seq in `[first, last]` the generation excludes, reading only the run blocks
    /// that overlap it, past the cache: what a merge drops.
    pub(crate) fn within(
        &self,
        shared: &Shared,
        first: u64,
        last: u64,
    ) -> Result<RoaringTreemap, LogError> {
        let runs = crate::visibility::Runs {
            fs: &*shared.fs,
            root: &shared.paths.root,
            header: self.header,
        };
        let mut out = RoaringTreemap::new();
        for (run, _) in &self.runs {
            runs.entries(run, first, last, |s, killer| {
                if killer <= self.coverage {
                    out.insert(s);
                }
            })?;
        }
        Ok(out)
    }
}

impl Shared {
    /// `run`'s entry in the exclusion cache, loaded whole while it fits `memory.query_bytes`.
    fn load_run(
        &self,
        runs: &crate::visibility::Runs,
        run: &TombstoneRun,
    ) -> Result<Arc<Excluded>, LogError> {
        self.cache_run(run, || {
            let (seqs, mut killed) = runs.load(run)?;
            Ok(match killed.is_empty() {
                true => Excluded::Set(seqs),
                false => {
                    // Pushed whole: up to half the capacity would be slack (thoth-ng-rtl).
                    killed.shrink_to_fit();
                    Excluded::Killed(killed)
                }
            })
        })
    }

    /// `run`'s entry in the exclusion cache, else `load`'s set, cached while it fits
    /// `memory.query_bytes`.
    fn cache_run(
        &self,
        run: &TombstoneRun,
        load: impl FnOnce() -> Result<Excluded, LogError>,
    ) -> Result<Arc<Excluded>, LogError> {
        let cache = &self.engine.caches.exclusions;
        // One load per run however many searches miss it at once: concurrent loads of a new
        // run were the 20M vector tail (thoth-ng-nmx5).
        cache.get_or_load_once(&(self.cache_tag, run.run_id), || {
            let set = load()?;
            let fits = cache::Lru::<(u64, u64), Excluded>::charge(&set) <= cache.budget();
            Ok(if fits { set } else { Excluded::TooLarge })
        })
    }

    /// Caches `run`, the consolidation of `inputs`, as the union of their sets, before it is
    /// published: else the first search after each consolidation loaded the whole new base,
    /// 270-540 ms at 40M on the write profile (thoth-ng-o1qu.6). An input not cached yet is
    /// loaded here; with one too large to cache, `run` is left to the searches, as before.
    pub(crate) fn cache_consolidated(
        &self,
        runs: &crate::visibility::Runs,
        run: &TombstoneRun,
        inputs: &[TombstoneRun],
    ) -> Result<(), LogError> {
        let mut seqs = RoaringTreemap::new();
        for input in inputs.iter().filter(|r| r.count > 0) {
            match &*self.load_run(runs, input)? {
                Excluded::Set(s) => seqs |= s,
                // A deferred run's entries all carry a killer, so these are all its put_seqs.
                Excluded::Killed(e) => seqs.extend(e.iter().map(|e| e.0)),
                Excluded::TooLarge => return Ok(()),
            }
        }
        self.cache_run(run, || Ok(Excluded::Set(seqs))).map(drop)
    }

    /// Drops `run_id`'s cached set: a consolidation whose publish failed.
    pub(crate) fn forget_run(&self, run_id: u64) {
        (self.engine.caches.exclusions).remove(&(self.cache_tag, run_id));
    }
}

/// One search's pin and PK-directory snapshot. Holding it keeps the pinned files on disk and
/// the snapshot's directory versions in fjall, so keep it for one query only.
pub struct SearchView {
    shared: Arc<Shared>,
    pin: Pin,
    pk: fjall::Snapshot,
    /// Also exclude what the PK snapshot no longer names (`LatestExclusions`).
    latest: bool,
    /// What the pinned generation excludes.
    exclusions: Exclusions,
    /// The Seq a Put shows through: the pinned generation's `visibility_seq`. One past it, which
    /// the Segments may cover already, may replace a Revision the generation does not exclude
    /// yet: shown, its document would be found twice (thoth-ng-5eyq.118).
    shown: u64,
}

impl SearchView {
    pub(crate) fn of(shared: &Arc<Shared>, pin: Pin, latest: bool) -> Self {
        let (m, v) = (pin.manifest(), &pin.manifest().visibility);
        let exclusions = Exclusions::new(m, &[&v.direct, &v.jobs], &v.deferred);
        exclusions.take_cached(shared);
        // The PK snapshot excludes what a Put replaced at once; and without a visibility worker
        // (`visibility.interval` 0) nothing ever is, so nothing waits for it.
        let shown = match latest || shared.engine.config.visibility.interval.is_zero() {
            true => u64::MAX,
            false => m.derived_checkpoints.visibility_seq,
        };
        SearchView {
            shown,
            pk: shared.engine.db.snapshot(),
            shared: Arc::clone(shared),
            pin,
            latest,
            exclusions,
        }
    }
}

impl Shard {
    /// Pins the committed manifest and snapshots the PK directory with it. Exclusions are the
    /// pinned visibility generation's (`Snapshot`): a Revision killed by a mutation the
    /// visibility worker has not consumed yet still shows, and a Put it has not does not, so a
    /// document replaced shows once throughout.
    pub fn search_view(&self) -> SearchView {
        self.view_of(false)
    }

    /// As [`Self::search_view`], and also excludes every Revision the PK snapshot no longer
    /// names (`LatestExclusions`): one Put read and one directory lookup per candidate.
    pub fn search_view_latest(&self) -> SearchView {
        self.view_of(true)
    }

    fn view_of(&self, latest: bool) -> SearchView {
        SearchView::of(&self.shared, self.pin(), latest)
    }
}

impl SearchView {
    pub fn pin(&self) -> &Pin {
        &self.pin
    }

    /// A search's turn on its Engine's cores (`cpu.max_searching_cores`), held until dropped.
    pub(crate) fn turn(&self) -> crate::cores::Turn {
        self.shared.engine.searching.turn()
    }

    /// The Engine's rerank readers, which also score a search's probed lists (V4).
    pub(crate) fn readers(&self) -> &crate::readers::Readers {
        &self.shared.engine.readers
    }

    /// Whether the view is of the Shard whose manifests `store` holds: the same Shard, not
    /// just the same identity.
    pub(crate) fn is_of(&self, store: &Arc<crate::manifest::ManifestStore>) -> bool {
        Arc::ptr_eq(&self.shared.manifests, store)
    }

    pub fn manifest(&self) -> &Arc<Manifest> {
        self.pin.manifest()
    }

    /// The Seq this view shows every Put through: covered by the pinned Segments, and consumed by
    /// the pinned visibility generation.
    pub(crate) fn shown_through(&self) -> u64 {
        self.manifest().segment_coverage().min(self.shown)
    }

    /// Whether `key` is visible in this view: consumed and not excluded by the pinned visibility
    /// generation and, for a `LatestExclusions` view, still its Primary key's Current revision
    /// in the PK snapshot (a Revision whose Put no pinned Pack holds was compacted away, so it
    /// is not).
    pub fn is_current(&self, key: DocKey) -> Result<bool, LogError> {
        self.is_current_put(key, None)
    }

    /// [`Self::is_current`], given `key`'s Primary key where the caller read its Put through
    /// this view's pin ([`Self::read_puts`]), so the Put is not read again (thoth-ng-e6m).
    pub(crate) fn is_current_put(&self, key: DocKey, pk: Option<&[u8]>) -> Result<bool, LogError> {
        if key.put_seq > self.shown || self.exclusions.contains(&self.shared, key.put_seq)? {
            return Ok(false);
        }
        if !self.latest {
            return Ok(true);
        }
        let read;
        let pk = match pk {
            Some(pk) => pk,
            // One frame per offered candidate, as gets and rerank read (0yp), not a whole block.
            None => match self.shared.read_frame_in(self.pin.manifest(), key)? {
                Some(revision) => {
                    read = revision;
                    &read.pk
                }
                None => return Ok(false),
            },
        };
        Ok(self.shared.pk.get_at(&self.pk, pk)? == Some(key))
    }

    /// The Put at each of `keys`, ascending, through the pinned Packs (`None` if no pinned Pack
    /// holds it), handed to `visit` in turn, read in place.
    pub(crate) fn read_puts<E: From<LogError>>(
        &self,
        keys: impl IntoIterator<Item = DocKey>,
        visit: impl FnMut(DocKey, Option<thoth_format::PutRef<'_>>) -> Result<(), E>,
    ) -> Result<(), E> {
        self.shared.read_puts_in(self.pin.manifest(), keys, visit)
    }

    /// As [`Self::read_puts`] of each of `keys`, reading only each Put's frame where it can
    /// (rerank), mapped by `f`; in any order. Read on this thread and the Engine's rerank
    /// readers together, each taking the next key; all are read before this returns, so this
    /// view's pin covers every read. Public for the ANN harness's Pack-backed vectors (lvp).
    pub fn read_frames<R: Send + 'static>(
        &self,
        keys: Vec<DocKey>,
        f: impl Fn(DocKey, Option<Revision>) -> R + Send + Sync + 'static,
    ) -> Vec<Result<R, LogError>> {
        let (shared, manifest) = (Arc::clone(&self.shared), Arc::clone(self.pin.manifest()));
        self.shared.engine.readers.map(keys, move |&key| {
            Ok(f(key, shared.read_frame_in(&manifest, key)?))
        })
    }

    /// Each key's Primary key and inline vectors of `field_id` (a valid Put has at most one),
    /// read as [`Self::read_rows`] reads but caching nothing: a training sample's Puts, or an
    /// exact scan's filter matches (ds2.74).
    pub(crate) fn read_samples<R: Send + 'static>(
        &self,
        keys: Vec<DocKey>,
        field_id: u16,
        f: impl Fn(DocKey, Option<FieldRead>) -> R + Send + Sync + 'static,
    ) -> Vec<Result<R, LogError>> {
        self.read_fields(keys, field_id, false, f)
    }

    fn read_fields<R: Send + 'static>(
        &self,
        keys: Vec<DocKey>,
        field_id: u16,
        cache: bool,
        f: impl Fn(DocKey, Option<FieldRead>) -> R + Send + Sync + 'static,
    ) -> Vec<Result<R, LogError>> {
        let (shared, manifest) = (Arc::clone(&self.shared), Arc::clone(self.pin.manifest()));
        let readers = &self.shared.engine.readers;
        // Runs of keys, so a run's Pack lookups are made once (thoth-ng-7wq9).
        let runs: Vec<Vec<DocKey>> = keys
            .chunks(run_len(keys.len(), readers.threads() + 1))
            .map(<[DocKey]>::to_vec)
            .collect();
        let read = readers.map(runs, move |run| {
            let mut memo = super::read::PackMemo::default();
            let read: Vec<_> = run
                .iter()
                .map(|&key| {
                    let read = shared.read_field_in(&manifest, key, field_id, cache, &mut memo)?;
                    Ok(f(key, read))
                })
                .collect();
            memo.flush(&shared);
            read
        });
        read.into_iter().flatten().collect()
    }

    /// As [`Self::read_frames`], each key's inline vector of `field_id` mapped by `f`: all
    /// its rows (1 for a single vector, 1..=`max_vectors` for token vectors, ADR-0013).
    /// `None` where no pinned Pack holds the Put, or it holds no vector of the field or two
    /// (an invalid row). Rerank reads its candidates here, and so will a rescore's window.
    /// Where it reads a frame alone, it reads only its head and the field's values
    /// (thoth-ng-nre.11). `row_bytes` is the most bytes one key's rows of the field take: the
    /// frames are cached only where [`caches_rows`] says so, else read as [`Self::read_samples`]
    /// reads.
    pub fn read_rows<R: Send + 'static>(
        &self,
        keys: Vec<DocKey>,
        field_id: u16,
        row_bytes: u64,
        f: impl Fn(DocKey, Option<InlineVector>) -> R + Send + Sync + 'static,
    ) -> Vec<Result<R, LogError>> {
        let cache = caches_rows(&self.shared.engine.config, keys.len(), row_bytes);
        self.read_fields(keys, field_id, cache, move |key, put| {
            let mut of_field = put.into_iter().flat_map(|p| p.vectors);
            match (of_field.next(), of_field.next()) {
                (Some(v), None) => f(key, Some(v)),
                _ => f(key, None),
            }
        })
    }
}

/// Whether a read of `n` keys' rows of `row_bytes` each caches the frames it reads: only while
/// they are at most `vector.rerank_cache_fraction` of `memory.block_cache_bytes`, so a large
/// rerank or rescore (top_k 1,000 at rerank 32: 32,000 frames, ~80 MB) does not flush the
/// blocks and frames text searches, gets and small reranks share the cache for (thoth-ng-8x1c).
pub(crate) fn caches_rows(config: &crate::config::EngineConfig, n: usize, row_bytes: u64) -> bool {
    n as f64 * row_bytes as f64
        <= config.memory.block_cache_bytes as f64 * config.vector.rerank_cache_fraction
}

/// Keys a reader takes at a time out of `n` read on `threads`: a few runs per thread, so a slow
/// run (a disk miss) leaves the rest to the others, of at most [`MAX_RUN`].
fn run_len(n: usize, threads: usize) -> usize {
    (n / (4 * threads.max(1))).clamp(1, MAX_RUN)
}

/// The longest run of keys [`run_len`] gives a reader.
const MAX_RUN: usize = 64;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_are_dealt_in_runs_of_at_most_64_a_few_per_thread() {
        assert_eq!(run_len(0, 9), 1);
        assert_eq!(run_len(5, 9), 1, "fewer keys than threads: one each");
        assert_eq!(run_len(320, 9), 8, "top_k 10: 40 runs over 9 threads");
        assert_eq!(run_len(32_000, 9), MAX_RUN, "top_k 1000: 500 runs");
        assert_eq!(run_len(100, 0), 25);
    }

    #[test]
    fn rows_are_cached_only_within_a_sixteenth_of_the_block_cache_by_default() {
        let mut c = crate::config::EngineConfig::default();
        // 1024-dim f16 rows: 6,144 candidates fill 12 MiB, top_k 192 at rerank 32.
        assert!(caches_rows(&c, 320, 2048), "top_k 10");
        assert!(caches_rows(&c, 6144, 2048));
        assert!(!caches_rows(&c, 6145, 2048));
        assert!(!caches_rows(&c, 32_000, 2048), "top_k 1000");
        c.vector.rerank_cache_fraction = 0.0;
        assert!(!caches_rows(&c, 1, 1));
        assert!(caches_rows(&c, 0, 2048), "nothing to read");
        c.vector.rerank_cache_fraction = 1e6;
        assert!(
            caches_rows(&c, 320_000, 2048),
            "top_k 10,000 caches, as before"
        );
    }

    #[test]
    fn a_killed_run_is_charged_its_capacity() {
        let mut e = Vec::with_capacity(1000);
        e.push((1u64, 2u64));
        assert!(Excluded::Killed(e).heap_bytes() >= 1000 * 16);
    }
}
