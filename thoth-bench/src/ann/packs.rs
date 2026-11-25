//! Raw vectors in real Packs, read for rerank through the engine's own path (thoth-ng-lvp):
//! [`Packs::read`] is `SearchView::read_frames` (es5: only each candidate's frame, on the
//! Engine's rerank readers in parallel), so frame sizes, f16 values and CRC checks are the
//! engine's. Pack and `.dir` files are opened cold ([`open_cold`]: O_DIRECT on Linux,
//! F_NOCACHE on macOS), so the page cache does not hide misses (ADR-0011 decision 4), and every
//! read issued while a rerank runs is counted.
use super::{Counters, Id, Vectors};
use std::borrow::Cow;
use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, Instant};
use thoth_engine::clock::ManualClock;
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::fs::{Fs, FsError, FsFile, RealFs};
use thoth_engine::log::{Engine, Shard, ShardIdentity};
use thoth_engine::telemetry::Telemetry;
use thoth_format::{encode_payload, DocKey, InlineVector, PayloadEncoding, Put, RecordBody};

/// O_DIRECT's alignment of offset, length and buffer: the largest logical block size in use.
const ALIGN: usize = 4096;

/// Opens `path` read-only for reads that bypass the page cache.
pub fn open_cold(path: &Path) -> std::io::Result<File> {
    let mut o = File::options();
    o.read(true);
    #[cfg(target_os = "linux")]
    std::os::unix::fs::OpenOptionsExt::custom_flags(&mut o, libc::O_DIRECT);
    let f = o.open(path)?;
    no_cache(&f);
    Ok(f)
}

/// macOS: reads and writes through `f` neither fill nor keep the page cache. Elsewhere a no-op
/// ([`open_cold`] uses O_DIRECT on Linux).
pub fn no_cache(f: &File) {
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: fcntl on an fd we own.
        unsafe { libc::fcntl(f.as_raw_fd(), libc::F_NOCACHE, 1) };
    }
    #[cfg(not(target_os = "macos"))]
    let _ = f;
}

/// Fills `buf` from `offset` of a file [`open_cold`] opened, and returns the bytes issued to
/// the device: on Linux the read is widened to [`ALIGN`] into an aligned buffer, as O_DIRECT
/// requires, then copied out. Past the end is `UnexpectedEof`.
pub fn read_cold(f: &File, offset: u64, buf: &mut [u8]) -> std::io::Result<u64> {
    if !cfg!(target_os = "linux") {
        f.read_exact_at(buf, offset)?;
        return Ok(buf.len() as u64);
    }
    let a = ALIGN as u64;
    let start = offset / a * a;
    let len = ((offset + buf.len() as u64).div_ceil(a) * a - start) as usize;
    let mut raw = vec![0u8; len + ALIGN];
    let skip = raw.as_ptr().align_offset(ALIGN);
    let aligned = &mut raw[skip..skip + len];
    let mut got = 0;
    // A short read is the file's end; a read from there would be unaligned.
    while got < len && got % ALIGN == 0 {
        match f.read_at(&mut aligned[got..], start + got as u64) {
            Ok(0) => break,
            Ok(n) => got += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    let from = (offset - start) as usize;
    if got < from + buf.len() {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    buf.copy_from_slice(&aligned[from..from + buf.len()]);
    Ok(len as u64)
}

/// What the cold files read while a rerank is counting.
#[derive(Default)]
struct Io {
    counting: AtomicBool,
    seen: Mutex<Seen>,
}

#[derive(Default)]
struct Seen {
    reads: u64,
    bytes: u64,
    /// Reads per thread: one thread's reads wait on each other, the threads' overlap.
    per_thread: HashMap<ThreadId, u64>,
    /// Each read's wall time, ns.
    read_ns: Vec<u64>,
}

/// [`RealFs`] with `.pack` and `.dir` files opened cold and counted.
struct ColdFs(Arc<Io>);
struct ColdFile {
    file: File,
    len: u64,
    io: Arc<Io>,
}

impl Fs for ColdFs {
    fn create(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.create(p)
    }
    fn open(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        if !p.extension().is_some_and(|e| e == "pack" || e == "dir") {
            return RealFs.open(p);
        }
        let file = open_cold(p)?;
        let len = file.metadata()?.len();
        let io = Arc::clone(&self.0);
        Ok(Box::new(ColdFile { file, len, io }))
    }
    fn open_append(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open_append(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> Result<(), FsError> {
        RealFs.rename(a, b)
    }
    fn remove(&self, p: &Path) -> Result<(), FsError> {
        RealFs.remove(p)
    }
    fn list(&self, p: &Path) -> Result<Vec<String>, FsError> {
        RealFs.list(p)
    }
    fn create_dir_all(&self, p: &Path) -> Result<(), FsError> {
        RealFs.create_dir_all(p)
    }
    fn sync_dir(&self, p: &Path) -> Result<(), FsError> {
        RealFs.sync_dir(p)
    }
}

fn read_only() -> FsError {
    FsError::Io(std::io::Error::other("opened read-only"))
}

impl FsFile for ColdFile {
    fn len(&self) -> u64 {
        self.len
    }
    fn append(&mut self, _: &[u8]) -> Result<(), FsError> {
        Err(read_only())
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        let t = Instant::now();
        let issued = read_cold(&self.file, offset, buf)?;
        if self.io.counting.load(Relaxed) {
            let mut s = self.io.seen.lock().unwrap();
            s.reads += 1;
            s.bytes += issued;
            *s.per_thread.entry(std::thread::current().id()).or_default() += 1;
            s.read_ns.push(t.elapsed().as_nanos() as u64);
        }
        Ok(())
    }
    fn set_len(&mut self, _: u64) -> Result<(), FsError> {
        Err(read_only())
    }
    fn sync_data(&self) -> Result<(), FsError> {
        Ok(())
    }
    fn sync_all(&self) -> Result<(), FsError> {
        Ok(())
    }
}

/// Removes the store's directory once the Shard and Engine are closed (the last field).
struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The text body of `rerank_io`'s documents, so a frame is a soak Put's size.
const BODY_BYTES: usize = 1000;
const FIELD: u16 = 4;
const SHARD: u32 = 1;

/// Entries `0..n` as Puts in one Shard's Packs, Id `i` the `i`-th Put, each its own PK so all
/// stay live (no compaction drops or re-blocks them; background compaction is off too).
pub struct Packs<'a> {
    shard: Shard,
    _engine: Engine,
    /// Id -> DocKey.
    keys: Vec<DocKey>,
    dims: usize,
    vector: Box<dyn Fn(Id) -> Vec<f32> + Sync + 'a>,
    io: Arc<Io>,
    /// shortcut: reranks through the Packs run one at a time, so each call's counts are its own
    /// (the readers' I/O is not tagged by caller); concurrent queries' wall times then include
    /// the wait. Upgrade with per-call I/O counts in the engine if loaded latency matters.
    one: Mutex<()>,
    _dir: Scratch,
}

impl<'a> Packs<'a> {
    /// Writes `n` entries of `dims` floats into a new Shard under `dir` (removed on drop) and
    /// waits until every one is sealed into a Pack. `vector(id)` is what ingest hands an index
    /// ([`Vectors::get`]); the Packs hold it rounded to f16.
    pub fn build(
        dir: &Path,
        n: usize,
        dims: usize,
        vector: impl Fn(Id) -> Vec<f32> + Sync + 'a,
    ) -> Self {
        assert!(!dir.exists(), "{}: exists", dir.display());
        std::fs::create_dir_all(dir).expect("packs dir");
        let scratch = Scratch(dir.to_owned());
        let mut config = EngineConfig::default();
        config.compaction.interval = Duration::ZERO;
        // FRAME_TABLES_MB: the frame table pool (P6), on top of the engine budget; 0 caches none.
        let tables = std::env::var("FRAME_TABLES_MB")
            .ok()
            .map(|v| v.parse::<u64>().expect("FRAME_TABLES_MB"));
        if let Some(mb) = tables {
            let bytes = (mb << 20).max(1);
            config.memory.engine_budget_bytes += bytes;
            config.memory.frame_table_cache_bytes = bytes;
        }
        // MAX_OPEN_PACKS / BLOCK_DIR_MB: the Pack handle budget and the block directory pool
        // (its excess over the default on top of the engine budget), unset the engine's
        // `pack.max_open_packs` and `memory.block_dir_cache_bytes`: to find which of the
        // engine's defaults a rerank over many Packs outgrows (thoth-ng-4x8).
        if let Ok(n) = std::env::var("MAX_OPEN_PACKS") {
            config.pack.max_open_packs = n.parse().expect("MAX_OPEN_PACKS");
        }
        if let Ok(mb) = std::env::var("BLOCK_DIR_MB") {
            let bytes = mb.parse::<u64>().expect("BLOCK_DIR_MB") << 20;
            config.memory.engine_budget_bytes +=
                bytes.saturating_sub(config.memory.block_dir_cache_bytes);
            config.memory.block_dir_cache_bytes = bytes;
        }
        let clock = Arc::new(ManualClock::new(0));
        let telemetry = Telemetry::new();
        let engine = telemetry
            .in_scope(|| Engine::open(&dir.join("db"), config))
            .expect("engine");
        let io = Arc::new(Io::default());
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: 1,
            shard_id: SHARD,
        };
        let shard = engine
            .open_shard(
                Arc::new(ColdFs(Arc::clone(&io))),
                &dir.join("shard"),
                identity,
                clock.clone(),
            )
            .expect("shard");
        let body = encode_payload(&[(1, ciborium::Value::Text("x".repeat(BODY_BYTES)))]);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut keys = Vec::with_capacity(n);
        let t = Instant::now();
        for from in (0..n).step_by(1000) {
            let to = (from + 1000).min(n);
            let records = super::par(to - from, |j| {
                let id = (from + j) as Id;
                RecordBody::Put(Put {
                    pk: id.to_be_bytes().to_vec(),
                    vectors: vec![InlineVector::f32(FIELD, vector(id))],
                    payload_encoding: PayloadEncoding::Cbor,
                    payload: body.clone(),
                })
            });
            let ack = rt
                .block_on(shard.append_batch(format!("b{from}").into_bytes(), records))
                .expect("append");
            // BatchStart, the Puts in order, BatchCommit.
            assert_eq!(ack.last_seq - ack.first_seq, (to - from) as u64 + 1);
            keys.extend((1..=(to - from) as u64).map(|j| DocKey {
                origin_shard_id: SHARD,
                put_seq: ack.first_seq + j,
            }));
        }
        clock.advance(Duration::from_secs(3600));
        let committed = shard.committed_seq();
        while shard.packs().last().is_none_or(|p| p.last_seq != committed) {
            std::thread::sleep(Duration::from_millis(50));
        }
        eprintln!(
            "{n} entries in {} Packs: {:?}",
            shard.packs().len(),
            t.elapsed()
        );
        if std::env::var("FRAME_TABLES_WARM").is_ok_and(|v| v == "1") {
            // A miss loads a Pack's every table: one frame read per Pack loads them all.
            let t = Instant::now();
            let firsts: Vec<u64> = shard.packs().iter().map(|p| p.min_put_seq).collect();
            let warm = keys.iter().filter(|k| firsts.contains(&k.put_seq));
            let view = shard.search_view();
            for r in view.read_frames(warm.copied().collect(), |_, _| ()) {
                r.expect("warm-up read");
            }
            let pool = telemetry.snapshot().pool_bytes(Pool::FrameTableCache);
            let pool = pool.expect("the pool's gauge");
            eprintln!(
                "frame tables: {pool} B resident for {n} Puts ({:.1} B/Put), warmed in {:?}",
                pool as f64 / n as f64,
                t.elapsed()
            );
        }
        Self {
            shard,
            _engine: engine,
            keys,
            dims,
            vector: Box::new(vector),
            io,
            one: Mutex::new(()),
            _dir: scratch,
        }
    }

    /// The wall time of each read counted since the last call, ns.
    pub fn take_read_ns(&self) -> Vec<u64> {
        std::mem::take(&mut self.io.seen.lock().unwrap().read_ns)
    }
}

impl Vectors for Packs<'_> {
    fn dims(&self) -> usize {
        self.dims
    }
    fn get(&self, id: Id) -> Cow<'_, [f32]> {
        Cow::Owned((self.vector)(id))
    }
    /// The engine's rerank read of `ids`' frames, widened to f32. Round trips: the most reads
    /// any one thread issued, as each thread's reads wait on each other.
    fn read(&self, ids: &[Id], c: &mut Counters) -> Vec<Cow<'_, [f32]>> {
        let _one = self.one.lock().unwrap();
        let mut keys: Vec<DocKey> = ids.iter().map(|&i| self.keys[i as usize]).collect();
        keys.sort_unstable_by_key(|k| k.put_seq);
        {
            let mut s = self.io.seen.lock().unwrap();
            (s.reads, s.bytes) = (0, 0);
            s.per_thread.clear();
        }
        self.io.counting.store(true, Relaxed);
        let view = self.shard.search_view();
        let rows = view.read_frames(keys, |key, put| {
            let put = put.expect("every entry is in a Pack");
            let mut row = Vec::new();
            put.vectors[0].widen_row_into(0, &mut row);
            (key.put_seq, row)
        });
        self.io.counting.store(false, Relaxed);
        let s = self.io.seen.lock().unwrap();
        c.ssd_reads += s.reads;
        c.ssd_bytes += s.bytes;
        c.round_trips += s.per_thread.values().copied().max().unwrap_or(0);
        let mut by_id: HashMap<Id, Vec<f32>> = rows
            .into_iter()
            .map(|r| {
                let (seq, row) = r.expect("rerank read");
                let id = self.keys.partition_point(|k| k.put_seq < seq) as Id;
                (id, row)
            })
            .collect();
        ids.iter()
            .map(|i| Cow::Owned(by_id.remove(i).expect("read")))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ann::Memory;

    #[test]
    fn packs_return_memorys_rows_in_f16_and_count_the_reads_issued() {
        let (n, dims) = (3_000, 64);
        let m = Memory {
            dims,
            rows: (0..n * dims)
                .map(|i| ((i * 7919) % 1000) as f32 / 37.0 - 13.0)
                .collect(),
        };
        let dir = tempfile::tempdir().unwrap();
        let p = Packs::build(&dir.path().join("packs"), n, dims, |i| {
            m.get(i).into_owned()
        });
        let ids: Vec<Id> = vec![2_999, 0, 1_500, 17, 2_000, 1];
        let mut c = Counters::default();
        let got = p.read(&ids, &mut c);
        for (&i, row) in ids.iter().zip(&got) {
            let mut want = Vec::new();
            InlineVector::f32(FIELD, m.get(i).into_owned()).widen_row_into(0, &mut want);
            assert_eq!(**row, want, "id {i}");
            assert_eq!(p.get(i), m.get(i));
        }
        // Each candidate: at least its frame, walked to from its block's first frame; a cold
        // `.dir` is read once per Pack.
        assert!(c.ssd_reads >= ids.len() as u64, "{c:?}");
        assert!(c.round_trips >= 1 && c.round_trips <= c.ssd_reads, "{c:?}");
        assert!(c.ssd_bytes >= (ids.len() * dims * 2) as u64, "{c:?}");
        if cfg!(target_os = "linux") {
            assert_eq!(c.ssd_bytes % ALIGN as u64, 0, "{c:?}");
        }
        assert_eq!(p.take_read_ns().len() as u64, c.ssd_reads);
        // Counts are per call: the same ids again read only cached frames.
        let mut again = Counters::default();
        p.read(&ids, &mut again);
        assert_eq!(again.ssd_reads, 0, "{again:?}");
        assert_eq!(p.read(&[], &mut again), Vec::<Cow<'_, [f32]>>::new());
    }

    #[test]
    fn cold_reads_are_exact_at_any_offset_and_length() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        let data: Vec<u8> = (0..10_000u32).map(|i| (i * 31 % 251) as u8).collect();
        std::fs::write(&path, &data).unwrap();
        let f = open_cold(&path).unwrap();
        for (at, len) in [
            (0, 1),
            (0, 4096),
            (1, 21),
            (4090, 12),
            (4095, 4098),
            (8000, 2000),
            (9_999, 1),
        ] {
            let mut buf = vec![0u8; len];
            let issued = read_cold(&f, at as u64, &mut buf).unwrap();
            assert_eq!(buf, data[at..at + len], "{at}+{len}");
            if cfg!(target_os = "linux") {
                let a = ALIGN;
                assert_eq!(issued as usize, (at + len).div_ceil(a) * a - at / a * a);
            } else {
                assert_eq!(issued as usize, len);
            }
        }
        let mut past = [0u8; 2];
        let e = read_cold(&f, 9_999, &mut past).unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::UnexpectedEof);
    }
}
