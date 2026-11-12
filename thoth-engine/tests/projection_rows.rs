//! Positioned row reads of Projections (ds2.27): the first read of a file verifies it whole and
//! caches its index in the Engine's budgeted Projection cache; later reads fetch only the
//! granules holding the row, and a file changed on disk since is refused, never misread.
mod common;
use ciborium::Value;
use common::derived::*;
use common::*;
use std::sync::Arc;
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::derived::{DerivedError, Deriver, IndexBuildPool, Step};
use thoth_engine::log::Shard;
use thoth_engine::manifest::ProjectionChunk;
use thoth_engine::telemetry::{Telemetry, CACHE_UNCACHED};
use thoth_format::{encode_payload, InlineVector, PayloadEncoding, Put, RecordBody};

const GRANULE: u32 = 64;

fn config() -> EngineConfig {
    let mut c = derived_config(64);
    c.projection.read_granule_bytes = GRANULE;
    c.validate().unwrap();
    c
}

/// `n` Puts, one per Batch: field 0 an integer, field 1 a long text, and a 4-dim vector.
fn ingest(h: &Harness, shard: &Shard, n: usize) {
    for i in 0..n {
        let fields = [
            (0, Value::Integer((i as i64).into())),
            (1, Value::Text(format!("{i} ").repeat(20))),
        ];
        let put = RecordBody::Put(Put {
            pk: format!("pk-{i}").into_bytes(),
            vectors: vec![InlineVector::f32(DENSE, vec![i as f32; 4])],
            payload_encoding: PayloadEncoding::Cbor,
            payload: encode_payload(&fields),
        });
        append(shard, &format!("op-{i}"), vec![put]).unwrap();
    }
    seal_now(h, shard);
    let mut d = Deriver::new(
        shard,
        IndexBuildPool::new(&h.config),
        vec![],
        h.config.clone(),
    )
    .unwrap();
    while !matches!(d.step().unwrap(), Step::Idle) {}
}

/// The chunks holding field 1, and each one's put_seqs with the field.
fn chunks(shard: &Shard) -> Vec<(ProjectionChunk, Vec<u64>)> {
    let pin = shard.pin();
    let files = shard.derived_files();
    pin.manifest()
        .projections
        .iter()
        .filter_map(|c| {
            let p = files.field(c, 1).unwrap()?;
            Some((c.clone(), p.iter().map(|(s, _)| s).collect()))
        })
        .collect()
}

#[test]
fn a_cached_index_reads_each_row_without_reading_the_whole_file() {
    let h = harness_with(config());
    let fs = Arc::new(ReadCountingFs::default());
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open(fs.clone()));
    ingest(&h, &shard, 60);
    let files = shard.derived_files();
    let (chunk, seqs) = chunks(&shard)
        .into_iter()
        .max_by_key(|c| c.1.len())
        .unwrap();
    assert!(seqs.len() >= 4, "{seqs:?}");
    let path = h.root.join(chunk.field_path(1));
    let len = std::fs::metadata(&path).unwrap().len();
    let read = || fs.bytes_read(&path);
    let before = read();
    let whole = files.field(&chunk, 1).unwrap().unwrap();
    assert_eq!(read() - before, len);
    // The first row read verifies the whole file; each later one reads only its granules.
    let before = read();
    files.field_row(&chunk, 1, seqs[0]).unwrap().unwrap();
    assert!(read() - before >= len);
    for &seq in &seqs[1..] {
        let before = read();
        let row = files.field_row(&chunk, 1, seq).unwrap().unwrap();
        assert_eq!(Some(row.get()), whole.get(seq));
        let text = format!("{:?}", row.get()).len() as u64;
        // Five column reads (kind, row ends, types, value ends, data), each at most one
        // granule past what it needs on either side.
        let bound = 5 * 2 * u64::from(GRANULE) + text;
        assert!(
            read() - before <= bound,
            "{} bytes for one row",
            read() - before
        );
    }
    // An absent row and a seq outside the chunk read nothing.
    let before = read();
    assert!(files
        .field_row(&chunk, 1, chunk.first_seq)
        .unwrap()
        .is_none());
    assert!(files
        .field_row(&chunk, 1, chunk.last_seq + 1)
        .unwrap()
        .is_none());
    assert!(
        files.field_row(&chunk, 7, seqs[0]).unwrap().is_none(),
        "no such field"
    );
    assert_eq!(read(), before);
    let cached = telemetry
        .snapshot()
        .pool_bytes(Pool::ProjectionCache)
        .unwrap();
    assert!(0 < cached && cached <= h.config.memory.projection_cache_bytes);
}

#[test]
fn a_projection_changed_on_disk_after_its_index_was_cached_fails_as_corrupt() {
    let h = harness_with(config());
    let shard = h.open_real();
    ingest(&h, &shard, 60);
    let files = shard.derived_files();
    let (chunk, seqs) = chunks(&shard)
        .into_iter()
        .max_by_key(|c| c.1.len())
        .unwrap();
    let before: Vec<_> = seqs
        .iter()
        .map(|&s| files.field_row(&chunk, 1, s).unwrap())
        .collect();
    // The last data byte, same length: only the CRCs can tell.
    let path = h.root.join(chunk.field_path(1));
    let mut bytes = std::fs::read(&path).unwrap();
    let n = bytes.len();
    bytes[n - 5] ^= 0x20;
    std::fs::write(&path, &bytes).unwrap();
    let mut refused = 0;
    for (&seq, expected) in seqs.iter().zip(&before) {
        match files.field_row(&chunk, 1, seq) {
            Ok(row) => assert_eq!(&row, expected, "seq {seq} read as other content"),
            Err(DerivedError::Corrupt { path: p, .. }) => {
                assert_eq!(p, path);
                refused += 1;
            }
            Err(e) => panic!("{e}"),
        }
    }
    assert!(refused > 0, "the changed row was read");
    // A refusal drops the index: the next read verifies the file again, which refuses it.
    assert!(matches!(
        files.field_row(&chunk, 1, seqs[0]),
        Err(DerivedError::Corrupt { .. })
    ));
    // A file of another length than its cached index is refused.
    let path = h.root.join(chunk.field_path(0));
    files.field_row(&chunk, 0, seqs[0]).unwrap();
    let v = std::fs::read(&path).unwrap();
    std::fs::write(&path, &v[..v.len() - 1]).unwrap();
    assert!(matches!(
        files.field_row(&chunk, 0, seqs[0]),
        Err(DerivedError::Corrupt { .. })
    ));
}

#[test]
fn the_projection_cache_stays_within_its_budget_and_a_closed_shard_releases_it() {
    let mut config = config();
    config.memory.projection_cache_bytes = 4096;
    config.validate().unwrap();
    let h = harness_with(config.clone());
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    ingest(&h, &shard, 120);
    let files = shard.derived_files();
    let chunks = chunks(&shard);
    assert!(chunks.len() >= 4, "{} chunks", chunks.len());
    let cached = || {
        telemetry
            .snapshot()
            .pool_bytes(Pool::ProjectionCache)
            .unwrap()
    };
    for _ in 0..2 {
        for (chunk, seqs) in &chunks {
            for &seq in seqs {
                let whole = files.field(chunk, 0).unwrap().unwrap();
                let row = files.field_row(chunk, 0, seq).unwrap().unwrap();
                assert_eq!(Some(row.get()), whole.get(seq));
                assert!(
                    cached() <= config.memory.projection_cache_bytes,
                    "{}",
                    cached()
                );
            }
        }
    }
    assert!(cached() > 0);
    let (chunk, seqs) = &chunks[0];
    drop(shard);
    assert_eq!(cached(), 0, "a closed Shard's indexes stay cached");
    assert!(matches!(
        files.field_row(chunk, 0, seqs[0]),
        Err(DerivedError::Closed)
    ));
}

#[test]
fn a_failed_read_fails_the_row_and_keeps_the_index() {
    use thoth_engine::fs::{FaultFs, OpKind};
    let h = harness_with(config());
    let counting = Arc::new(ReadCountingFs::default());
    let fault = Arc::new(FaultFs::new(counting.clone()));
    let shard = h.open(fault.clone());
    ingest(&h, &shard, 60);
    let files = shard.derived_files();
    let (chunk, seqs) = chunks(&shard)
        .into_iter()
        .max_by_key(|c| c.1.len())
        .unwrap();
    let path = h.root.join(chunk.field_path(1));
    let expected = files.field_row(&chunk, 1, seqs[1]).unwrap();
    // The next read_at fails: the row read reports the filesystem's error, not damage.
    fault.fail_at(OpKind::ReadAt, fault.op_count(OpKind::ReadAt) + 1);
    match files.field_row(&chunk, 1, seqs[1]) {
        Err(DerivedError::Fs(_)) => {}
        other => panic!("expected the read's error, got {other:?}"),
    }
    // The index stayed cached: the retry reads only the row's granules.
    let before = counting.bytes_read(&path);
    assert_eq!(files.field_row(&chunk, 1, seqs[1]).unwrap(), expected);
    let len = std::fs::metadata(&path).unwrap().len();
    assert!(counting.bytes_read(&path) - before < len / 2);
}

#[test]
fn a_corrupt_header_or_bitmap_on_disk_fails_the_first_read_and_caches_nothing() {
    let h = harness_with(config());
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    ingest(&h, &shard, 60);
    let files = shard.derived_files();
    let (chunk, seqs) = chunks(&shard)
        .into_iter()
        .max_by_key(|c| c.1.len())
        .unwrap();
    let cached = || {
        telemetry
            .snapshot()
            .pool_bytes(Pool::ProjectionCache)
            .unwrap()
    };
    let path = h.root.join(chunk.field_path(1));
    let good = std::fs::read(&path).unwrap();
    // The file header's magic, then the presence bitmap just past the fixed body fields.
    for at in [0, thoth_format::FileHeader::LEN + 36 + 1] {
        let mut bad = good.clone();
        bad[at] ^= 0x10;
        std::fs::write(&path, &bad).unwrap();
        match files.field_row(&chunk, 1, seqs[0]) {
            Err(DerivedError::Corrupt { path: p, .. }) => assert_eq!(p, path),
            other => panic!("byte {at}: {other:?}"),
        }
        assert_eq!(cached(), 0, "byte {at}: a refused file was cached");
    }
    std::fs::write(&path, &good).unwrap();
    assert!(files.field_row(&chunk, 1, seqs[0]).unwrap().is_some());
    assert!(cached() > 0);
}

#[test]
fn an_index_over_the_whole_budget_is_served_but_never_cached_and_charges_only_its_pool() {
    let mut config = config();
    config.memory.projection_cache_bytes = 1;
    config.validate().unwrap();
    let h = harness_with(config);
    let fs = Arc::new(ReadCountingFs::default());
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open(fs.clone()));
    ingest(&h, &shard, 60);
    let files = shard.derived_files();
    let (chunk, seqs) = chunks(&shard)
        .into_iter()
        .max_by_key(|c| c.1.len())
        .unwrap();
    let whole = files.field(&chunk, 1).unwrap().unwrap();
    let path = h.root.join(chunk.field_path(1));
    let len = std::fs::metadata(&path).unwrap().len();
    let pools = || {
        let snap = telemetry.snapshot();
        Pool::ALL.map(|p| snap.pool_bytes(p))
    };
    let before = pools();
    for &seq in &seqs {
        let read = fs.bytes_read(&path);
        let row = files.field_row(&chunk, 1, seq).unwrap().unwrap();
        assert_eq!(Some(row.get()), whole.get(seq));
        assert!(
            fs.bytes_read(&path) - read >= len,
            "served from a cache it does not fit"
        );
    }
    assert_eq!(pools(), before, "row reads charged a pool");
    let pool = [("pool", Pool::ProjectionCache.name())];
    let uncached = telemetry.snapshot().counter(CACHE_UNCACHED, &pool);
    assert_eq!(
        uncached,
        Some(seqs.len() as u64),
        "each verify counted as uncached"
    );
    assert_eq!(
        telemetry.snapshot().pool_bytes(Pool::ProjectionCache),
        Some(0)
    );
}

#[test]
fn a_row_read_racing_the_gc_of_its_chunk_returns_the_verified_row_or_fails_cleanly() {
    use thoth_engine::manifest::{rowset_path, ManifestDelta};
    let h = harness_with(config());
    let shard = Arc::new(h.open_real());
    ingest(&h, &shard, 60);
    let files = shard.derived_files();
    let (old, seqs) = chunks(&shard)
        .into_iter()
        .max_by_key(|c| c.1.len())
        .unwrap();
    let expected: Vec<_> = seqs
        .iter()
        .map(|&s| files.field_row(&old, 1, s).unwrap())
        .collect();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader = {
        let (files, old, seqs, stop) = (files.clone(), old.clone(), seqs.clone(), stop.clone());
        std::thread::spawn(move || {
            let (mut served, mut failed) = (0, 0);
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                for (&seq, expected) in seqs.iter().zip(&expected) {
                    // No pin: GC may delete the file under the reader at any point.
                    match files.field_row(&old, 1, seq) {
                        Ok(row) => {
                            assert_eq!(&row, expected, "seq {seq} read as other content");
                            served += 1;
                        }
                        Err(DerivedError::Fs(_)) => failed += 1,
                        Err(e) => panic!("seq {seq}: {e}"),
                    }
                }
            }
            (served, failed)
        })
    };
    // A lost Rowset rolls the derived state back: the same Seqs are rebuilt under a new
    // generation, and GC deletes the old chunk's files once nothing references them.
    let first = shard.pin().manifest().segments[0].rowset_id;
    std::fs::remove_file(h.root.join(rowset_path(first))).unwrap();
    let mut d = Deriver::new(
        &shard,
        IndexBuildPool::new(&h.config),
        vec![],
        h.config.clone(),
    )
    .unwrap();
    while !matches!(d.step().unwrap(), Step::Idle) {}
    shard.publish(ManifestDelta::default()).unwrap();
    shard.gc().unwrap();
    let old_path = h.root.join(old.field_path(1));
    eventually("the old chunk's files are deleted", || !old_path.exists());
    std::thread::sleep(std::time::Duration::from_millis(20));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let (served, _) = reader.join().unwrap();
    assert!(served > 0);
    assert!(matches!(
        files.field_row(&old, 1, seqs[0]),
        Err(DerivedError::Fs(_))
    ));
    // The rebuilt chunk, a new generation of the same Seqs, reads its own file.
    let (new, new_seqs) = chunks(&shard)
        .into_iter()
        .find(|(c, _)| c.first_seq == old.first_seq)
        .unwrap();
    assert_ne!(new.generation, old.generation);
    let whole = files.field(&new, 1).unwrap().unwrap();
    for &seq in &new_seqs {
        let row = files.field_row(&new, 1, seq).unwrap().unwrap();
        assert_eq!(Some(row.get()), whole.get(seq));
    }
}

/// A cold miss reads and verifies the whole file (the format has one CRC over the whole body,
/// so nothing less can be verified); concurrent misses of one file share that load.
#[test]
fn concurrent_misses_of_one_projection_share_one_load() {
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    let slow = Arc::new(AtomicBool::new(false));
    let fs = Arc::new(ReadCountingFs::with_read_hook({
        let slow = slow.clone();
        Arc::new(move || {
            if slow.load(Relaxed) {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        })
    }));
    let h = harness_with(config());
    let shard = h.open(fs.clone());
    ingest(&h, &shard, 60);
    let files = shard.derived_files();
    let (chunk, seqs) = chunks(&shard)
        .into_iter()
        .max_by_key(|c| c.1.len())
        .unwrap();
    let [p0, p1] = [0, 1].map(|f| h.root.join(chunk.field_path(f)));
    let len0 = std::fs::metadata(&p0).unwrap().len();
    let before = fs.bytes_read(&p0);
    let t = std::time::Instant::now();
    files.field_row(&chunk, 0, seqs[0]).unwrap().unwrap();
    eprintln!(
        "one cold miss: {} bytes of a {len0}-byte file in {:?}",
        fs.bytes_read(&p0) - before,
        t.elapsed()
    );
    // Eight readers miss one cold file at once, each read slowed so their loads would overlap.
    let len = std::fs::metadata(&p1).unwrap().len();
    let whole = files.field(&chunk, 1).unwrap().unwrap();
    let before = fs.bytes_read(&p1);
    slow.store(true, Relaxed);
    let readers = 8;
    let barrier = std::sync::Barrier::new(readers);
    let t = std::time::Instant::now();
    std::thread::scope(|s| {
        for i in 0..readers {
            let (files, chunk, barrier, whole) = (&files, &chunk, &barrier, &whole);
            let seq = seqs[i % seqs.len()];
            s.spawn(move || {
                barrier.wait();
                let row = files.field_row(chunk, 1, seq).unwrap().unwrap();
                assert_eq!(Some(row.get()), whole.get(seq));
            });
        }
    });
    let read = fs.bytes_read(&p1) - before;
    eprintln!(
        "{readers} concurrent cold misses: {read} bytes of a {len}-byte file in {:?}",
        t.elapsed()
    );
    // One load, then each reader's five column reads, each at most a granule past its row on
    // either side (a text value spans up to 80 bytes here); a second load is `len` more.
    let rows = readers as u64 * (5 * 2 * u64::from(GRANULE) + 128);
    assert!(
        read <= len + rows,
        "{read} bytes: the misses loaded the file more than once"
    );
}

/// A file shrinking under a read (`UnexpectedEof`) fails the row with the filesystem's error,
/// never serves other content, and the next read refuses the shorter file.
#[test]
fn a_short_read_fails_the_row_and_the_shorter_file_is_refused_next() {
    use std::path::PathBuf;
    use thoth_engine::fs::FsError;
    let truncate: Arc<std::sync::Mutex<Option<(PathBuf, u64)>>> = Default::default();
    let fs = Arc::new(ReadCountingFs::with_read_hook({
        let truncate = truncate.clone();
        Arc::new(move || {
            if let Some((path, len)) = truncate.lock().unwrap().take() {
                let f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
                f.set_len(len).unwrap();
            }
        })
    }));
    let h = harness_with(config());
    let shard = h.open(fs.clone());
    ingest(&h, &shard, 60);
    let files = shard.derived_files();
    let (chunk, seqs) = chunks(&shard)
        .into_iter()
        .max_by_key(|c| c.1.len())
        .unwrap();
    let path = h.root.join(chunk.field_path(1));
    let good = std::fs::read(&path).unwrap();
    let eof = |r: Result<_, DerivedError>| matches!(r, Err(DerivedError::Fs(FsError::Io(e))) if e.kind() == std::io::ErrorKind::UnexpectedEof);
    let corrupt = |r: Result<_, DerivedError>| matches!(r, Err(DerivedError::Corrupt { .. }));
    // A miss: the file shrinks between its open and the whole-file read.
    *truncate.lock().unwrap() = Some((path.clone(), good.len() as u64 / 2));
    assert!(eof(files.field_row(&chunk, 1, seqs[0])));
    assert!(
        corrupt(files.field_row(&chunk, 1, seqs[0])),
        "nothing was cached, so the shorter file is verified and refused"
    );
    std::fs::write(&path, &good).unwrap();
    let last = *seqs.last().unwrap();
    let expected = files.field_row(&chunk, 1, last).unwrap();
    // A hit: the file shrinks to its header under the open handle, below the row's granules.
    *truncate.lock().unwrap() = Some((path.clone(), thoth_format::FileHeader::LEN as u64));
    assert!(eof(files.field_row(&chunk, 1, last)));
    assert!(
        corrupt(files.field_row(&chunk, 1, last)),
        "a file of another length than its verified index is refused"
    );
    std::fs::write(&path, &good).unwrap();
    assert_eq!(files.field_row(&chunk, 1, last).unwrap(), expected);
}
