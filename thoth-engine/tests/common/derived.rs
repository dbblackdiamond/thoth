//! Helpers for derived-state tests: sealing configs, a recording Index definition double, and
//! checks of Projections and Rowsets against the Canonical log.
use super::*;
use ciborium::Value;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;
use thoth_engine::derived::{
    IndexBuildError, IndexOutput, SegmentBuild, SegmentIndexBuild, SegmentIndexBuilder,
};
use thoth_format::{decode_payload, DocKey, Put, VectorRow, VectorRowBuf};

pub const DENSE: u16 = 100;
pub const SPARSE: u16 = 101;

/// Seals every few KiB and merges every `fan_in` Segments of a tier.
pub fn derived_config(fan_in: u32) -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
    c.segments.merge_fan_in = fan_in;
    c.segments.max_segments_per_shard = fan_in.max(64);
    c.projection.chunk_bytes = 64 * 1024;
    c.projection.poll_interval = Duration::from_millis(2);
    c.projection.backoff_interval = Duration::from_millis(2);
    c.validate().unwrap();
    c
}

/// Seals whatever the active log holds: ages it past `log.seal_age`, then waits.
pub fn seal_now(h: &Harness, shard: &Shard) {
    let committed = shard.committed_seq();
    h.clock.advance(h.config.log.seal_age);
    eventually("the active log seals", || {
        shard
            .packs()
            .last()
            .is_some_and(|p| p.last_seq == committed)
    });
}

/// Every committed Put, as `(put_seq, Put)`, up to `last_seq`.
pub fn puts_through(shard: &Shard, last_seq: u64) -> Vec<(u64, Put)> {
    let mut out = Vec::new();
    shard
        .replay(1, |r| {
            if let RecordBody::Put(p) = &r.body {
                if r.seq <= last_seq {
                    out.push((r.seq, p.clone()));
                }
            }
        })
        .unwrap();
    out
}

/// What one Index definition double saw for one Segment: its DocKeys in ordinal order.
#[derive(Debug, Clone, PartialEq)]
pub struct Built {
    pub segment_id: u64,
    pub rowset_id: u64,
    pub tier: u32,
    pub memory_bytes: u64,
    pub doc_keys: Vec<DocKey>,
}

/// An Index definition that records every Rowset entry it is given, writes them to a file, and
/// can be told to fail in the middle of the next build.
pub struct RecordingBuilder {
    pub id: u64,
    pub fail_next: AtomicBool,
    pub builds: Mutex<Vec<Built>>,
    pub begun: AtomicUsize,
    /// Builds begun and not yet dropped, and the most at once.
    pub live: AtomicUsize,
    pub peak: AtomicUsize,
    /// The threads its builds were given Rowset entries on.
    pub threads: Mutex<std::collections::HashSet<std::thread::ThreadId>>,
    /// Its builds want no thread of their own (`SegmentIndexBuild::wants_thread`).
    pub cheap: AtomicBool,
}

impl RecordingBuilder {
    pub fn new(id: u64) -> Arc<Self> {
        Arc::new(Self {
            id,
            fail_next: AtomicBool::new(false),
            builds: Mutex::default(),
            begun: AtomicUsize::new(0),
            live: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            threads: Mutex::default(),
            cheap: AtomicBool::new(false),
        })
    }
}

struct RecordingBuild {
    owner: Arc<RecordingBuilder>,
    segment: SegmentBuild,
    keys: Vec<DocKey>,
    fail: bool,
}

pub struct Shared(pub Arc<RecordingBuilder>);

impl SegmentIndexBuilder for Shared {
    fn definition_id(&self) -> u64 {
        self.0.id
    }

    fn begin(&self, segment: &SegmentBuild) -> Result<Box<dyn SegmentIndexBuild>, IndexBuildError> {
        self.0.begun.fetch_add(1, Ordering::SeqCst);
        let live = self.0.live.fetch_add(1, Ordering::SeqCst) + 1;
        self.0.peak.fetch_max(live, Ordering::SeqCst);
        Ok(Box::new(RecordingBuild {
            owner: Arc::clone(&self.0),
            segment: segment.clone(),
            keys: Vec::new(),
            fail: self.0.fail_next.swap(false, Ordering::SeqCst),
        }))
    }
}

impl Drop for RecordingBuild {
    fn drop(&mut self) {
        self.owner.live.fetch_sub(1, Ordering::SeqCst);
    }
}

impl SegmentIndexBuild for RecordingBuild {
    fn add(&mut self, ordinal: u32, doc_key: DocKey, _put: &Put) -> Result<(), IndexBuildError> {
        assert_eq!(
            ordinal as usize,
            self.keys.len(),
            "ordinals arrive in order"
        );
        self.owner
            .threads
            .lock()
            .unwrap()
            .insert(std::thread::current().id());
        if self.fail && ordinal == 1 {
            return Err(IndexBuildError::Failed("injected failure mid-build".into()));
        }
        self.keys.push(doc_key);
        Ok(())
    }

    fn wants_thread(&self) -> bool {
        !self.owner.cheap.load(Ordering::SeqCst)
    }

    fn finish(mut self: Box<Self>, out: &mut IndexOutput<'_>) -> Result<(), IndexBuildError> {
        if self.fail {
            return Err(IndexBuildError::Failed("injected failure at finish".into()));
        }
        let bytes: Vec<u8> = self.keys.iter().flat_map(|k| k.encode()).collect();
        out.write("keys", &bytes)?;
        self.owner.builds.lock().unwrap().push(Built {
            segment_id: self.segment.segment_id,
            rowset_id: self.segment.rowset_id,
            tier: self.segment.tier,
            memory_bytes: self.segment.memory_bytes,
            doc_keys: std::mem::take(&mut self.keys),
        });
        Ok(())
    }
}

pub fn cbor(v: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    ciborium::into_writer(v, &mut out).unwrap();
    out
}

/// Every sealed Put's every field reads back from its Projection exactly as its payload holds
/// it, and every vector row reads back by put_seq.
pub fn check_projections(shard: &Shard) {
    let pin = shard.pin();
    let m = pin.manifest();
    let sealed = m.canonical_checkpoint();
    assert_eq!(m.projections.last().map(|c| c.last_seq), Some(sealed));
    let files = shard.derived_files();
    let puts = puts_through(shard, u64::MAX);
    assert!(puts.iter().any(|(s, _)| *s > sealed) || shard.committed_seq() == sealed);
    for chunk in &m.projections {
        let mut fields = BTreeMap::new();
        for f in 0..8u16 {
            fields.insert(f, files.field(chunk, f).unwrap());
        }
        let vectors: BTreeMap<u16, _> = [DENSE, SPARSE]
            .into_iter()
            .map(|f| (f, files.vectors(chunk, f).unwrap()))
            .collect();
        for (put_seq, put) in puts
            .iter()
            .filter(|(s, _)| (chunk.first_seq..=chunk.last_seq).contains(s))
        {
            let payload: BTreeMap<u16, Value> =
                decode_payload(&put.payload).unwrap().into_iter().collect();
            for (f, projection) in &fields {
                let got = projection.as_ref().and_then(|p| p.get(*put_seq));
                match payload.get(f) {
                    None => assert!(got.is_none(), "put_seq {put_seq} field {f}: {got:?}"),
                    Some(v) => {
                        let got =
                            got.unwrap_or_else(|| panic!("put_seq {put_seq} field {f} missing"));
                        let got = got.to_cbor().unwrap().expect("valid");
                        assert_eq!(cbor(&got), cbor(v), "put_seq {put_seq} field {f}");
                    }
                }
            }
            for (f, projection) in &vectors {
                let canonical = put.vectors.iter().find(|v| v.field_id == *f);
                let got = projection.as_ref().and_then(|p| p.get(*put_seq));
                match (canonical, got) {
                    (None, None) => {}
                    (Some(v), Some(VectorRow::Present(bytes))) => {
                        let le: Vec<u8> = v.values.iter().flat_map(|x| x.to_le_bytes()).collect();
                        assert_eq!(bytes, &le[..], "put_seq {put_seq} vector {f}");
                    }
                    (Some(v), Some(VectorRow::Invalid)) => assert_ne!(
                        v.values.len() as u32,
                        projection.as_ref().unwrap().dims(),
                        "only rows of other dimensions are invalid"
                    ),
                    other => panic!("put_seq {put_seq} vector {f}: {other:?}"),
                }
            }
        }
    }
}

/// Positioned row reads (J6) return what the whole file holds: every Put, and Seqs that are
/// not Puts or lie outside the chunk.
pub fn check_projection_rows(shard: &Shard) {
    let pin = shard.pin();
    let files = shard.derived_files();
    let puts = puts_through(shard, u64::MAX);
    for chunk in &pin.manifest().projections {
        let fields: Vec<_> = (0..8u16)
            .map(|f| (f, files.field(chunk, f).unwrap()))
            .collect();
        let vectors: Vec<_> = [DENSE, SPARSE]
            .into_iter()
            .map(|f| (f, files.vectors(chunk, f).unwrap()))
            .collect();
        let edges = [chunk.first_seq, chunk.last_seq, chunk.last_seq + 1];
        let seqs = puts
            .iter()
            .map(|(s, _)| *s)
            .filter(|s| (chunk.first_seq..=chunk.last_seq).contains(s));
        for seq in seqs.chain(edges) {
            for (f, projection) in &fields {
                let whole = projection.as_ref().and_then(|p| p.get(seq));
                let row = files.field_row(chunk, *f, seq).unwrap();
                assert_eq!(
                    format!("{whole:?}"),
                    format!("{:?}", row.as_ref().map(|r| r.get())),
                    "row read of seq {seq} field {f}"
                );
            }
            for (f, projection) in &vectors {
                let whole = projection
                    .as_ref()
                    .and_then(|p| p.get(seq))
                    .map(|r| match r {
                        VectorRow::Present(b) => VectorRowBuf::Present(b.to_vec()),
                        VectorRow::Invalid => VectorRowBuf::Invalid,
                    });
                let row = files.vector_row(chunk, *f, seq).unwrap();
                assert_eq!(whole, row, "row read of seq {seq} vector {f}");
            }
        }
    }
}

/// Each Segment's Rowset holds exactly the Puts of its Seq range in put_seq order, dead
/// revisions included until a merge drops them.
pub fn check_rowsets(shard: &Shard, live_only_above_tier_0: bool) {
    let pin = shard.pin();
    let m = pin.manifest();
    let files = shard.derived_files();
    let puts = puts_through(shard, m.canonical_checkpoint());
    for s in &m.segments {
        let info = m
            .rowsets
            .iter()
            .find(|r| r.rowset_id == s.rowset_id)
            .unwrap();
        let rowset = files.rowset(info).unwrap();
        let keys = rowset.doc_keys().unwrap();
        let mut expected: Vec<DocKey> = puts
            .iter()
            .filter(|(seq, _)| (s.first_seq..=s.last_seq).contains(seq))
            .map(|(seq, _)| DocKey {
                origin_shard_id: IDENTITY.shard_id,
                put_seq: *seq,
            })
            .collect();
        if s.tier > 0 && live_only_above_tier_0 {
            expected.retain(|k| {
                let (_, put) = puts.iter().find(|(seq, _)| *seq == k.put_seq).unwrap();
                shard.get(&put.pk).unwrap().map(|r| r.doc_key) == Some(*k)
            });
        }
        assert_eq!(keys, expected, "Segment {} tier {}", s.segment_id, s.tier);
        assert_eq!(info.doc_keys, keys.len() as u64);
        for (ordinal, key) in keys.iter().enumerate() {
            assert_eq!(rowset.doc_key(ordinal as u32).unwrap(), *key);
            assert_eq!(rowset.ordinal_of(*key).unwrap(), Some(ordinal as u32));
        }
        assert_eq!(
            rowset
                .ordinal_of(DocKey {
                    origin_shard_id: 9,
                    put_seq: 1
                })
                .unwrap(),
            None
        );
    }
}

/// A definition whose builds wait in `begin` until released: to hold a step mid-flight.
pub struct BlockingBuilder {
    pub entered: Mutex<std::sync::mpsc::Sender<()>>,
    pub release: Mutex<std::sync::mpsc::Receiver<()>>,
    /// Builds of a lower tier go straight on.
    pub min_tier: u32,
}

impl BlockingBuilder {
    /// The builder, a receiver told when a build begins, and a sender that lets it go on.
    pub fn new() -> (
        Arc<Self>,
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        Self::from_tier(0)
    }

    /// The same, blocking only builds of `min_tier` and up: 1 blocks merges alone.
    pub fn from_tier(
        min_tier: u32,
    ) -> (
        Arc<Self>,
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release) = std::sync::mpsc::channel();
        (
            Arc::new(Self {
                entered: Mutex::new(entered),
                release: Mutex::new(release),
                min_tier,
            }),
            entered_rx,
            release_tx,
        )
    }
}

impl SegmentIndexBuilder for BlockingBuilder {
    fn definition_id(&self) -> u64 {
        8
    }

    fn begin(&self, segment: &SegmentBuild) -> Result<Box<dyn SegmentIndexBuild>, IndexBuildError> {
        if segment.tier >= self.min_tier {
            let _ = self.entered.lock().unwrap().send(());
            let _ = self.release.lock().unwrap().recv();
        }
        Shared(RecordingBuilder::new(8)).begin(segment)
    }
}

/// For merges that raced ingest: each merged Rowset holds every Revision of its range that is
/// current now, and otherwise only Revisions of its range, in put_seq order. A superseded one
/// may stay when its successor was not in a Segment yet at merge time (R4).
pub fn check_rowsets_hold_every_current_revision(shard: &Shard) {
    let pin = shard.pin();
    let m = pin.manifest();
    let files = shard.derived_files();
    let puts = puts_through(shard, m.canonical_checkpoint());
    for s in &m.segments {
        let info = m
            .rowsets
            .iter()
            .find(|r| r.rowset_id == s.rowset_id)
            .unwrap();
        let keys = files.rowset(info).unwrap().doc_keys().unwrap();
        let in_range: Vec<(DocKey, &Put)> = puts
            .iter()
            .filter(|(seq, _)| (s.first_seq..=s.last_seq).contains(seq))
            .map(|(seq, p)| {
                (
                    DocKey {
                        origin_shard_id: IDENTITY.shard_id,
                        put_seq: *seq,
                    },
                    p,
                )
            })
            .collect();
        let mut candidates = in_range.iter().map(|(k, _)| *k);
        assert!(
            keys.iter().all(|k| candidates.any(|c| c == *k)),
            "Segment {}: entries outside its range or out of order",
            s.segment_id
        );
        for (k, put) in &in_range {
            if shard.get(&put.pk).unwrap().map(|r| r.doc_key) == Some(*k) {
                assert!(
                    keys.contains(k),
                    "Segment {} lost current {k:?}",
                    s.segment_id
                );
            }
        }
    }
}
