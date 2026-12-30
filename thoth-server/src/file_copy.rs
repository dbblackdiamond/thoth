//! Copying a file from another Node (clustering design sections 7.3 and 8): a Node offers a
//! file under a name ([`Offers`]), and another copies it by that name ([`fetch`]), checked
//! against the BLAKE3 hash it was given. A Codebook's file goes this way, and a Move's Packs
//! and derived files.
//!
//! The transport carries whole messages, so a file goes in chunks: each request asks for the
//! chunk at an offset, and is answered with at most [`CHUNK_BYTES`] of the file and the file's
//! length. A copy has up to [`CHUNKS_IN_FLIGHT`] calls in flight and writes their chunks in
//! order, so each side holds a few chunks whatever the file's size; a chunk fits the in-memory
//! transport and the cluster listener alike, well under its `MAX_MESSAGE_BYTES`; and a call
//! with no answer is sent again for the same offset.
//! A request names a file the Node offered, never a path, so it reaches nothing else.
use crate::transport::{CallError, Handler, Transport};
use ciborium::Value;
use futures_util::{stream, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use thoth_engine::fs::{Fs, FsError};

/// The most bytes of a file one answer carries.
pub const CHUNK_BYTES: usize = 4 << 20;
/// Calls for one chunk that may go unanswered in a row before the copy gives up.
pub(crate) const ATTEMPTS: u32 = 8;
/// How long a call waits for its answer.
pub(crate) const CALL_WAIT: Duration = Duration::from_secs(30);
/// The wait before a call is sent again, doubled each time up to a second.
pub(crate) const RETRY_WAIT: Duration = Duration::from_millis(20);
/// The chunks a Node reads at once for the others, each up to [`CHUNK_BYTES`]; more wait.
pub const CHUNK_READS: usize = 4;
/// The chunks of one file a copy asks for at once: as many as its source reads at once, so
/// that the next chunks are read and on their way while one is written (`thoth-ng-b3eg`).
pub const CHUNKS_IN_FLIGHT: usize = CHUNK_READS;

/// The pace of what a Move reads from its source, a byte rate (`server.move_bytes_per_second`,
/// `thoth-ng-93ez`): each read waits its turn, so that over any span the reads that start take
/// at most the rate's bytes, besides one read's; a span left idle saves none. Unpaced at 0. It
/// counts every byte taken, paced or not: a Move's progress.
#[derive(Debug, Default)]
pub struct Pace {
    bytes_per_second: u64,
    /// When the next read may start, if one was taken; the bytes taken so far.
    next: Mutex<(Option<tokio::time::Instant>, u64)>,
}

impl Pace {
    pub fn new(bytes_per_second: u64) -> Self {
        Self {
            bytes_per_second,
            next: Mutex::default(),
        }
    }

    /// Waits for the turn of a read of `bytes`: until the reads taken before have had their time
    /// at the rate.
    pub async fn take(&self, bytes: u64) {
        let start = {
            let mut next = self.next.lock().unwrap_or_else(|p| p.into_inner());
            next.1 += bytes;
            if self.bytes_per_second == 0 {
                return;
            }
            let now = tokio::time::Instant::now();
            let start = next.0.map_or(now, |n| n.max(now));
            let took = Duration::from_secs_f64(bytes as f64 / self.bytes_per_second as f64);
            next.0 = Some(start + took);
            start
        };
        tokio::time::sleep_until(start).await;
    }

    /// Whether it paces at all.
    pub fn paces(&self) -> bool {
        self.bytes_per_second > 0
    }

    /// The bytes taken so far.
    pub fn taken(&self) -> u64 {
        self.next.lock().unwrap_or_else(|p| p.into_inner()).1
    }
}

/// A file another Node offers, as a copy of it is asked for ([`fetch`]): its name there, the
/// place it goes relative to the copier's directory, and its length and BLAKE3 hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Offered {
    pub name: String,
    pub path: String,
    pub len: u64,
    pub hash: [u8; 32],
}

/// The files a Node serves to the others, each under the name it was offered as.
#[derive(Default)]
pub struct Offers(Mutex<HashMap<String, PathBuf>>);

impl Offers {
    /// Serves the file at `path` as `name`, in place of any earlier one, until withdrawn.
    pub fn offer(&self, name: &str, path: &Path) {
        self.lock().insert(name.to_owned(), path.to_owned());
    }

    /// Serves `name` no more: a copy of it under way fails.
    pub fn withdraw(&self, name: &str) {
        self.lock().remove(name);
    }

    /// Serves no name that starts with `prefix` any more.
    pub fn withdraw_under(&self, prefix: &str) {
        self.lock().retain(|name, _| !name.starts_with(prefix));
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, PathBuf>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }
}

/// A request for a chunk of an offered file. An enum, so that none of the other messages the
/// Node's handler serves (Raft's, joins) decodes as one: their variants have other names.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum FileRequest {
    /// The chunk of the file offered as `name` from `offset`.
    FileRead { name: String, offset: u64 },
}

/// The answer to a [`FileRequest::FileRead`].
#[derive(Serialize, Deserialize)]
pub(crate) struct Chunk {
    /// The whole file's.
    pub(crate) len: u64,
    /// Up to [`CHUNK_BYTES`] from the offset, as a CBOR byte string: a `Vec<u8>` would go as
    /// an array of integers.
    pub(crate) bytes: Value,
}

/// Why a copy failed. Nothing of the file is at its place, and a file there before is as it was.
#[derive(Debug, thiserror::Error)]
pub enum CopyError {
    /// The Node offers no file by that name, holds another cluster key, or answered what does
    /// not follow.
    #[error("{0}")]
    Refused(String),
    /// Calls for one chunk went unanswered 8 times in a row, over about 2 seconds of waits.
    #[error("{0}")]
    Unreachable(String),
    #[error("the file copied does not hash to the hash expected")]
    HashMismatch,
    #[error(transparent)]
    Fs(#[from] FsError),
}

fn cbor(value: &impl Serialize) -> Vec<u8> {
    let mut out = Vec::new();
    ciborium::into_writer(value, &mut out).expect("a message encodes");
    out
}

/// What a Node serves: the chunks of the files `offers` holds, read through `fs`, at most
/// [`CHUNK_READS`] at once, and every other request through `rest`.
pub fn handler(fs: Arc<dyn Fs>, offers: Arc<Offers>, rest: Handler) -> Handler {
    let reads = Arc::new(tokio::sync::Semaphore::new(CHUNK_READS));
    Arc::new(move |request: Vec<u8>| {
        let Ok(FileRequest::FileRead { name, offset }) = ciborium::from_reader(&request[..]) else {
            return rest(request);
        };
        let (fs, path) = (Arc::clone(&fs), offers.lock().get(&name).cloned());
        let reads = Arc::clone(&reads);
        Box::pin(async move {
            let _turn = reads.acquire_owned().await;
            let read = tokio::task::spawn_blocking(move || read(&*fs, path, &name, offset));
            cbor(&read.await.unwrap_or_else(|e| Err(e.to_string())))
        })
    })
}

/// The chunk from `offset` of the file at `path`, offered as `name`, or why not. The message
/// names no path: the peer knows only the name.
fn read(fs: &dyn Fs, path: Option<PathBuf>, name: &str, offset: u64) -> Result<Chunk, String> {
    let path = path.ok_or_else(|| format!("no file is offered as `{name}`"))?;
    let failed = |e: FsError| format!("`{name}` cannot be read: {e}");
    let file = fs.open(&path).map_err(failed)?;
    let len = file.len();
    let left = (len.checked_sub(offset)).ok_or_else(|| format!("`{name}` ends before {offset}"))?;
    let mut bytes = vec![0; left.min(CHUNK_BYTES as u64) as usize];
    file.read_at(offset, &mut bytes).map_err(failed)?;
    Ok(Chunk {
        len,
        bytes: Value::Bytes(bytes),
    })
}

/// Copies the file the Node at `from` offers as `name` to `to`, through `fs` and `transport`,
/// and returns once it is there, whole and durable. The file is `len` bytes: a Node that
/// answers another length is refused before its chunk is written, so it cannot fill the disk.
/// It is written as `to` + `.tmp` and renamed to `to` only once its bytes hash to `hash`
/// (BLAKE3) and are synced, so `to` is never a part of the file. A failed copy removes its
/// `.tmp`; one dropped or cut by a crash may leave it, and the next copy to `to` removes it and
/// starts over. `to`'s directory must exist, and one copy at a time goes to `to`.
pub async fn fetch(
    fs: &Arc<dyn Fs>,
    transport: &dyn Transport,
    from: &str,
    name: &str,
    (hash, len): (&[u8; 32], u64),
    to: &Path,
) -> Result<(), CopyError> {
    let unpaced = &Pace::default();
    fetch_within(
        fs,
        transport,
        from,
        name,
        (hash, len),
        (to, CALL_WAIT, unpaced),
    )
    .await
}

/// [`fetch`], each call waiting `wait` for its answer instead of [`CALL_WAIT`]: a copier with
/// another Node to copy from gives up on one that takes calls and answers none after
/// [`ATTEMPTS`] waits, not 8 of 30 s (`thoth-ng-oj9f`); and each chunk asked in its turn of
/// `pace`, as a Move's copy asks them.
pub async fn fetch_within(
    fs: &Arc<dyn Fs>,
    transport: &dyn Transport,
    from: &str,
    name: &str,
    (hash, len): (&[u8; 32], u64),
    (to, wait, pace): (&Path, Duration, &Pace),
) -> Result<(), CopyError> {
    let mut tmp = to.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    let read = (from, wait, pace);
    let copied = copy(fs, transport, read, name, (hash, len), &tmp, to).await;
    if copied.is_err() {
        let _ = fs.remove(&tmp);
    }
    copied
}

async fn copy(
    fs: &Arc<dyn Fs>,
    transport: &dyn Transport,
    (from, wait, pace): (&str, Duration, &Pace),
    name: &str,
    (hash, total): (&[u8; 32], u64),
    tmp: &Path,
    to: &Path,
) -> Result<(), CopyError> {
    let (f, t) = (Arc::clone(fs), tmp.to_owned());
    let mut file = blocking(move || {
        match f.remove(&t) {
            Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
            removed => removed?,
        }
        f.create(&t)
    })
    .await?;
    let mut hasher = blake3::Hasher::new();
    // Every chunk asked, a few at once, and taken in order; an empty file's one chunk too, so
    // that its source answers its length.
    let offsets = (0..total.max(1)).step_by(CHUNK_BYTES);
    let ask = |offset: u64| async move {
        pace.take((total - offset).min(CHUNK_BYTES as u64)).await;
        let chunk = read_chunk(transport, (from, wait), name, offset).await;
        (offset, chunk)
    };
    let mut chunks = stream::iter(offsets).map(ask).buffered(CHUNKS_IN_FLIGHT);
    while let Some((offset, chunk)) = chunks.next().await {
        let chunk = chunk?;
        let bytes = chunk.bytes.into_bytes().unwrap_or_default();
        if chunk.len != total || bytes.len() as u64 != (total - offset).min(CHUNK_BYTES as u64) {
            let at = format!("{offset} of {total} bytes, the file at {}", chunk.len);
            return Err(CopyError::Refused(format!(
                "`{from}` answered a chunk of `{name}` at {at} that does not follow"
            )));
        }
        (file, hasher) = blocking(move || {
            file.append(&bytes)?;
            hasher.update(&bytes);
            Ok((file, hasher))
        })
        .await?;
    }
    if hasher.finalize() != blake3::Hash::from_bytes(*hash) {
        return Err(CopyError::HashMismatch);
    }
    let (f, tmp, to) = (Arc::clone(fs), tmp.to_owned(), to.to_owned());
    blocking(move || {
        file.sync_data()?;
        drop(file);
        f.crash_point("file_copy.synced")?;
        f.rename(&tmp, &to)?;
        f.crash_point("file_copy.renamed")?;
        let dir = to.parent().filter(|d| !d.as_os_str().is_empty());
        f.sync_dir(dir.unwrap_or(Path::new(".")))
    })
    .await
}

/// The chunk of `name` from `offset`, each call waiting `call_wait` for its answer and sent
/// again while it has none.
async fn read_chunk(
    transport: &dyn Transport,
    (from, call_wait): (&str, Duration),
    name: &str,
    offset: u64,
) -> Result<Chunk, CopyError> {
    let request = cbor(&FileRequest::FileRead {
        name: name.to_owned(),
        offset,
    });
    let (mut attempt, mut wait) = (1, RETRY_WAIT);
    loop {
        let call = tokio::time::timeout(call_wait, transport.call(from, request.clone())).await;
        let failed = match call {
            Ok(Ok(answer)) => {
                return match ciborium::from_reader::<Result<Chunk, String>, _>(&answer[..]) {
                    Ok(Ok(chunk)) => Ok(chunk),
                    Ok(Err(e)) => Err(CopyError::Refused(format!("`{from}` refused: {e}"))),
                    Err(e) => Err(CopyError::Refused(format!(
                        "`{from}` answered `{name}` with what does not decode: {e}"
                    ))),
                };
            }
            Ok(Err(e @ CallError::Refused(_))) => return Err(CopyError::Refused(e.to_string())),
            Ok(Err(e)) => e.to_string(),
            Err(_) => format!("no answer from `{from}` within {call_wait:?}"),
        };
        if attempt == ATTEMPTS {
            return Err(CopyError::Unreachable(failed));
        }
        tracing::debug!(from, name, offset, error = %failed, "a chunk of a file is asked again");
        // A call to a Node gone fails at once: waited out as long as one waits for a connection, as
        // a copy begun again loses all it had.
        transport.while_gone(from).await;
        tokio::time::sleep(wait).await;
        (attempt, wait) = (attempt + 1, (wait * 2).min(Duration::from_secs(1)));
    }
}

/// Runs `f`, which reaches the disk, off the async threads.
async fn blocking<R: Send + 'static>(
    f: impl FnOnce() -> Result<R, FsError> + Send + 'static,
) -> Result<R, CopyError> {
    let done = tokio::task::spawn_blocking(f).await;
    Ok(done.map_err(|e| FsError::Io(std::io::Error::other(e)))??)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{CatalogStore, Cluster, NodeAddr};
    use crate::transport::{Faults, InMemoryNetwork};
    use std::collections::BTreeSet;
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use thoth_engine::fs::{FaultFs, FsFile, OpKind, RealFs};

    /// `len` bytes no two chunks of which are alike.
    fn bytes(len: usize) -> Vec<u8> {
        let mut out = vec![0; len];
        blake3::Hasher::new().finalize_xof().fill(&mut out);
        out
    }

    fn hash(bytes: &[u8]) -> [u8; 32] {
        *blake3::hash(bytes).as_bytes()
    }

    /// Runs `f` on one thread in paused time, as the in-memory transport's tests do.
    fn paused<T>(f: impl Future<Output = T>) -> T {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        rt.block_on(f)
    }

    /// A Node `a` on `network` offering what `offers` holds beside an echo, every chunk asked
    /// logged as its offset and the length of its answer. `cut` runs before each one is read.
    fn serve(
        network: &Arc<InMemoryNetwork>,
        offers: &Arc<Offers>,
        cut: impl Fn(u64) + Send + Sync + 'static,
    ) -> Arc<Mutex<Vec<(u64, usize)>>> {
        let echo: Handler = Arc::new(|request| Box::pin(async move { request }));
        let files = handler(Arc::new(RealFs), Arc::clone(offers), echo);
        let asked = Arc::<Mutex<Vec<(u64, usize)>>>::default();
        let log = Arc::clone(&asked);
        let logged: Handler = Arc::new(move |request: Vec<u8>| {
            let read = ciborium::from_reader(&request[..]);
            let Ok(FileRequest::FileRead { offset, .. }) = read else {
                return files(request);
            };
            cut(offset);
            let (answer, log) = (files(request), Arc::clone(&log));
            Box::pin(async move {
                let answer = answer.await;
                log.lock().unwrap().push((offset, answer.len()));
                answer
            })
        });
        network.serve("a", logged);
        asked
    }

    /// The names in `dir`.
    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_file_of_several_chunks_is_copied_whole_through_a_lossy_network_a_few_chunks_at_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let (source, to) = (dir.path().join("source"), dir.path().join("copy"));
        let file = bytes(2 * CHUNK_BYTES + 123);
        std::fs::write(&source, &file).unwrap();
        let faults = Faults {
            drop: 0.2,
            max_delay: Duration::from_millis(5),
        };
        let network = InMemoryNetwork::new(5, faults);
        let offers = Arc::new(Offers::default());
        offers.offer("f", &source);
        let asked = serve(&network, &offers, |_| {});
        let fs: Arc<dyn Fs> = Arc::new(RealFs);
        let b = network.transport("b");
        paused(fetch(
            &fs,
            &*b,
            "a",
            "f",
            (&hash(&file), file.len() as u64),
            &to,
        ))
        .unwrap();
        assert_eq!(std::fs::read(&to).unwrap(), file);
        assert_eq!(names(dir.path()), ["copy", "source"]);
        // Each chunk asked, again while lost; each answer a chunk at most, besides its framing.
        let asked = asked.lock().unwrap().clone();
        let offsets: Vec<u64> = asked.iter().map(|(o, _)| *o).collect();
        let chunks = [0, CHUNK_BYTES as u64, 2 * CHUNK_BYTES as u64];
        let distinct: BTreeSet<u64> = offsets.iter().copied().collect();
        assert_eq!(distinct, chunks.into(), "{offsets:?}");
        assert!(offsets.len() > 3, "the seed loses some: {offsets:?}");
        assert!(
            asked.iter().all(|(_, n)| *n <= CHUNK_BYTES + 64),
            "{asked:?}"
        );
    }

    #[test]
    fn a_file_whose_bytes_do_not_hash_as_expected_is_refused_and_nothing_of_it_is_left() {
        let dir = tempfile::tempdir().unwrap();
        let (source, to) = (dir.path().join("source"), dir.path().join("copy"));
        std::fs::write(&source, bytes(CHUNK_BYTES + 1)).unwrap();
        std::fs::write(&to, "an earlier copy").unwrap();
        let network = InMemoryNetwork::new(1, Faults::default());
        let offers = Arc::new(Offers::default());
        offers.offer("f", &source);
        serve(&network, &offers, |_| {});
        let fs: Arc<dyn Fs> = Arc::new(RealFs);
        let b = network.transport("b");
        let len = CHUNK_BYTES as u64 + 1;
        let copied = paused(fetch(&fs, &*b, "a", "f", (&[7; 32], len), &to));
        assert!(matches!(copied, Err(CopyError::HashMismatch)), "{copied:?}");
        assert_eq!(std::fs::read(&to).unwrap(), b"an earlier copy");
        assert_eq!(names(dir.path()), ["copy", "source"]);
    }

    #[test]
    fn a_node_that_answers_another_length_than_expected_is_refused_at_its_first_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let (source, to) = (dir.path().join("source"), dir.path().join("copy"));
        let file = bytes(2 * CHUNK_BYTES);
        std::fs::write(&source, &file).unwrap();
        std::fs::write(&to, "an earlier copy").unwrap();
        let network = InMemoryNetwork::new(1, Faults::default());
        let offers = Arc::new(Offers::default());
        offers.offer("f", &source);
        let asked = serve(&network, &offers, |_| {});
        let (fs, b): (Arc<dyn Fs>, _) = (Arc::new(RealFs), network.transport("b"));
        // A file longer than the copier expects, or shorter: nothing of it is written, and no
        // more of it asked than the chunks asked at once.
        for len in [CHUNK_BYTES as u64, 100 * CHUNK_BYTES as u64] {
            asked.lock().unwrap().clear();
            let copied = paused(fetch(&fs, &*b, "a", "f", (&hash(&file), len), &to));
            assert!(matches!(copied, Err(CopyError::Refused(_))), "{copied:?}");
            assert!(asked.lock().unwrap().len() <= CHUNKS_IN_FLIGHT, "{len}");
            assert_eq!(std::fs::read(&to).unwrap(), b"an earlier copy");
            assert_eq!(names(dir.path()), ["copy", "source"]);
        }
    }

    /// `RealFs`, its reads slowed, counting those in flight now and at most.
    struct SlowReads(Arc<[AtomicUsize; 2]>);
    struct SlowFile(Box<dyn FsFile>, Arc<[AtomicUsize; 2]>);

    impl Fs for SlowReads {
        fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            RealFs.create(path)
        }
        fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            Ok(Box::new(SlowFile(RealFs.open(path)?, Arc::clone(&self.0))))
        }
        fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            RealFs.open_append(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
            RealFs.rename(from, to)
        }
        fn remove(&self, path: &Path) -> Result<(), FsError> {
            RealFs.remove(path)
        }
        fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
            RealFs.list(dir)
        }
        fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
            RealFs.create_dir_all(path)
        }
        fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
            RealFs.sync_dir(dir)
        }
    }

    impl FsFile for SlowFile {
        fn len(&self) -> u64 {
            self.0.len()
        }
        fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
            self.0.append(buf)
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
            let [now, most] = &*self.1;
            most.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(20));
            now.fetch_sub(1, Ordering::SeqCst);
            self.0.read_at(offset, buf)
        }
        fn set_len(&mut self, len: u64) -> Result<(), FsError> {
            self.0.set_len(len)
        }
        fn sync_data(&self) -> Result<(), FsError> {
            self.0.sync_data()
        }
        fn sync_all(&self) -> Result<(), FsError> {
            self.0.sync_all()
        }
    }

    #[test]
    fn a_node_reads_at_most_chunk_reads_chunks_at_once_for_the_others() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let file = bytes(1000);
        std::fs::write(&source, &file).unwrap();
        let network = InMemoryNetwork::new(1, Faults::default());
        let offers = Arc::new(Offers::default());
        offers.offer("f", &source);
        let reads = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        let echo: Handler = Arc::new(|request| Box::pin(async move { request }));
        let slow: Arc<dyn Fs> = Arc::new(SlowReads(Arc::clone(&reads)));
        network.serve("a", handler(slow, offers, echo));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let copies = (0..4 * CHUNK_READS).map(|i| {
                let (b, to) = (network.transport("b"), dir.path().join(format!("copy-{i}")));
                let (fs, hash): (Arc<dyn Fs>, _) = (Arc::new(RealFs), hash(&file));
                tokio::spawn(async move { fetch(&fs, &*b, "a", "f", (&hash, 1000), &to).await })
            });
            for copy in copies.collect::<Vec<_>>() {
                copy.await.unwrap().unwrap();
            }
        });
        assert_eq!(reads[1].load(Ordering::SeqCst), CHUNK_READS);
    }

    #[test]
    fn a_copy_asks_for_chunks_in_flight_chunks_at_once_and_writes_them_in_order_whatever_order_they_come_in(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (source, to) = (dir.path().join("source"), dir.path().join("copy"));
        let file = bytes(CHUNKS_IN_FLIGHT * CHUNK_BYTES + 1);
        std::fs::write(&source, &file).unwrap();
        let network = InMemoryNetwork::new(1, Faults::default());
        let offers = Arc::new(Offers::default());
        offers.offer("f", &source);
        serve(&network, &offers, |_| {});
        // Each chunk answered later than the one after it; the chunks asked counted.
        let calls = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        let counted = Arc::clone(&calls);
        network.wrap("a", move |files| {
            Arc::new(move |request: Vec<u8>| {
                let read = ciborium::from_reader(&request[..]);
                let Ok(FileRequest::FileRead { offset, .. }) = read else {
                    return files(request);
                };
                let (answer, counted) = (files(request), Arc::clone(&counted));
                Box::pin(async move {
                    let [now, most] = &*counted;
                    most.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                    let later = 100 - offset / CHUNK_BYTES as u64;
                    tokio::time::sleep(Duration::from_millis(later)).await;
                    now.fetch_sub(1, Ordering::SeqCst);
                    answer.await
                })
            })
        });
        let (fs, b): (Arc<dyn Fs>, _) = (Arc::new(RealFs), network.transport("b"));
        let len = file.len() as u64;
        paused(fetch(&fs, &*b, "a", "f", (&hash(&file), len), &to)).unwrap();
        assert!(std::fs::read(&to).unwrap() == file);
        assert_eq!(calls[1].load(Ordering::SeqCst), CHUNKS_IN_FLIGHT);
    }

    /// Whether `took` is `seconds`, to the millisecond the timer rounds to.
    fn about(took: Duration, seconds: f64) -> bool {
        (took.as_secs_f64() - seconds).abs() < 0.005
    }

    #[test]
    fn a_pace_starts_each_read_once_those_taken_before_had_their_time_at_its_rate() {
        paused(async {
            let (pace, start) = (Pace::new(1 << 20), tokio::time::Instant::now());
            // Three reads of 1 MiB at once, at 1 MiB a second: a second apart.
            let read = || async { (pace.take(1 << 20).await, start.elapsed()).1 };
            let started = futures_util::future::join3(read(), read(), read()).await;
            let started = [started.0, started.1, started.2];
            assert!(
                about(started[0], 0.0) && about(started[1], 1.0),
                "{started:?}"
            );
            assert!(about(started[2], 2.0), "{started:?}");
            // Ten seconds idle save none: the next two go half a second apart.
            tokio::time::sleep(Duration::from_secs(10)).await;
            pace.take(512 << 10).await;
            assert!(about(start.elapsed(), 12.0), "{:?}", start.elapsed());
            pace.take(1).await;
            assert!(about(start.elapsed(), 12.5), "{:?}", start.elapsed());
            assert_eq!(pace.taken(), (3 << 20) + (512 << 10) + 1);
            // Unpaced, a read never waits, and is counted.
            let unpaced = Pace::new(0);
            for _ in 0..3 {
                unpaced.take(1 << 40).await;
            }
            assert!(about(start.elapsed(), 12.5) && unpaced.taken() == 3 << 40);
        });
    }

    #[test]
    fn a_paced_copy_asks_its_source_for_no_more_than_the_pace_s_bytes_besides_one_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let (source, to) = (dir.path().join("source"), dir.path().join("copy"));
        let file = bytes(5 * CHUNK_BYTES + 1);
        std::fs::write(&source, &file).unwrap();
        let network = InMemoryNetwork::new(1, Faults::default());
        let offers = Arc::new(Offers::default());
        offers.offer("f", &source);
        // When each chunk was read on the source, from the copy's start.
        let start = Arc::new(Mutex::new(None::<tokio::time::Instant>));
        let read_at = Arc::<Mutex<Vec<(u64, Duration)>>>::default();
        let (at, log) = (Arc::clone(&start), Arc::clone(&read_at));
        serve(&network, &offers, move |offset| {
            let since = at.lock().unwrap().unwrap().elapsed();
            log.lock().unwrap().push((offset, since));
        });
        let (fs, b): (Arc<dyn Fs>, _) = (Arc::new(RealFs), network.transport("b"));
        // A chunk a second: the copy takes 5 s, its sixth chunk, of one byte, read at once.
        let pace = Pace::new(CHUNK_BYTES as u64);
        let took = paused(async {
            *start.lock().unwrap() = Some(tokio::time::Instant::now());
            let file = (&hash(&file), file.len() as u64);
            fetch_within(&fs, &*b, "a", "f", file, (&to, CALL_WAIT, &pace))
                .await
                .unwrap();
            start.lock().unwrap().unwrap().elapsed()
        });
        assert!(std::fs::read(&to).unwrap() == file);
        assert!(about(took, 5.0), "{took:?}");
        let read_at = read_at.lock().unwrap().clone();
        assert_eq!(read_at.len(), 6, "{read_at:?}");
        for (offset, since) in read_at {
            let chunk = offset / CHUNK_BYTES as u64;
            assert!(about(since, chunk as f64), "{offset} at {since:?}");
        }
        assert_eq!(pace.taken(), file.len() as u64);
    }

    #[test]
    fn only_a_file_the_node_offered_is_served_and_any_other_request_goes_on() {
        let dir = tempfile::tempdir().unwrap();
        let (source, to) = (dir.path().join("source"), dir.path().join("copy"));
        let file = bytes(10);
        std::fs::write(&source, &file).unwrap();
        let network = InMemoryNetwork::new(1, Faults::default());
        let offers = Arc::new(Offers::default());
        offers.offer("f", &source);
        serve(&network, &offers, |_| {});
        let (fs, b): (Arc<dyn Fs>, _) = (Arc::new(RealFs), network.transport("b"));
        let copy = |name: &str| {
            paused(fetch(
                &fs,
                &*b,
                "a",
                name,
                (&hash(&file), file.len() as u64),
                &to,
            ))
        };
        let path = source.to_str().unwrap();
        for name in ["g", "", "../source", "f/../f", path, &format!("{path}/..")] {
            let copied = copy(name);
            assert!(
                matches!(&copied, Err(CopyError::Refused(_))),
                "{name}: {copied:?}"
            );
            assert_eq!(names(dir.path()), ["source"]);
        }
        copy("f").unwrap();
        assert_eq!(std::fs::read(&to).unwrap(), file);
        // Withdrawn, it is refused.
        offers.withdraw("f");
        assert!(matches!(copy("f"), Err(CopyError::Refused(_))));
        // A chunk past its end is refused.
        offers.offer("f", &source);
        let past = cbor(&FileRequest::FileRead {
            name: "f".into(),
            offset: 11,
        });
        let answer = paused(b.call("a", past)).unwrap();
        let answer: Result<Chunk, String> = ciborium::from_reader(&answer[..]).unwrap();
        assert_eq!(answer.err().unwrap(), "`f` ends before 11");
        // Any other message is served as before.
        assert_eq!(paused(b.call("a", cbor(&"raft"))).unwrap(), cbor(&"raft"));
        // A Node holding another cluster key is refused.
        let other = network
            .keyed(Some(blake3::hash(b"another key")))
            .transport("b");
        let copied = paused(fetch(
            &fs,
            &*other,
            "a",
            "f",
            (&hash(&file), file.len() as u64),
            &to,
        ));
        assert!(matches!(copied, Err(CopyError::Refused(_))), "{copied:?}");
    }

    #[test]
    fn a_copy_cut_off_from_its_node_resumes_where_it_stood_and_gives_up_on_one_that_stays_cut() {
        let dir = tempfile::tempdir().unwrap();
        let (source, to) = (dir.path().join("source"), dir.path().join("copy"));
        let file = bytes((CHUNKS_IN_FLIGHT + 1) * CHUNK_BYTES + 1);
        std::fs::write(&source, &file).unwrap();
        let network = InMemoryNetwork::new(1, Faults::default());
        let offers = Arc::new(Offers::default());
        offers.offer("f", &source);
        // The answer to the chunk asked once the first is in is lost as the two Nodes are cut,
        // for 100 ms, with those of any chunk then in flight.
        let cut_at = (CHUNKS_IN_FLIGHT * CHUNK_BYTES) as u64;
        let (cut, once) = (Arc::clone(&network), std::sync::Once::new());
        let asked = serve(&network, &offers, move |offset| {
            if offset == cut_at {
                once.call_once(|| {
                    cut.partition("a", "b");
                    let heal = Arc::clone(&cut);
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        heal.heal();
                    });
                });
            }
        });
        let fs: Arc<dyn Fs> = Arc::new(RealFs);
        let b = network.transport("b");
        paused(fetch(
            &fs,
            &*b,
            "a",
            "f",
            (&hash(&file), file.len() as u64),
            &to,
        ))
        .unwrap();
        assert_eq!(std::fs::read(&to).unwrap(), file);
        // Its chunk was served, its answer lost, and asked again once healed: never the first.
        let offsets: Vec<u64> = asked.lock().unwrap().iter().map(|(o, _)| *o).collect();
        let times = |offset| offsets.iter().filter(|&&o| o == offset).count();
        assert_eq!((times(0), times(cut_at) > 1), (1, true), "{offsets:?}");
        let chunks = (0..file.len() as u64).step_by(CHUNK_BYTES);
        assert_eq!(BTreeSet::from_iter(offsets.clone()), chunks.collect());
        // Cut for good: it gives up, and leaves nothing.
        std::fs::remove_file(&to).unwrap();
        network.partition("a", "b");
        let copied = paused(fetch(
            &fs,
            &*b,
            "a",
            "f",
            (&hash(&file), file.len() as u64),
            &to,
        ));
        assert!(
            matches!(copied, Err(CopyError::Unreachable(_))),
            "{copied:?}"
        );
        assert_eq!(names(dir.path()), ["source"]);
    }

    #[test]
    fn a_copy_cut_by_a_power_cut_at_any_step_leaves_the_file_whole_or_absent_and_is_made_again() {
        let file = bytes(CHUNK_BYTES + 5);
        let hash = hash(&file);
        let ops = [
            (OpKind::Remove, 1),
            (OpKind::Create, 1),
            (OpKind::Append, 1),
            (OpKind::Append, 2),
            (OpKind::SyncData, 1),
            (OpKind::Rename, 1),
            (OpKind::SyncDir, 1),
        ];
        let points = ["file_copy.synced", "file_copy.renamed"];
        let cuts = (ops.iter().map(|&(op, nth)| (Some((op, nth)), None)))
            .chain(points.iter().map(|&p| (None, Some(p))));
        // What each cut left, besides the source.
        let mut left = BTreeSet::new();
        for (op, point) in cuts {
            // A cut drops what no directory sync covered; or, from seed 7, keeps the `.tmp`'s
            // create; from seed 3, its rename too.
            for seed in [None, Some(7), Some(3)] {
                let dir = tempfile::tempdir().unwrap();
                let (source, to) = (dir.path().join("source"), dir.path().join("copy"));
                std::fs::write(&source, &file).unwrap();
                let network = InMemoryNetwork::new(1, Faults::default());
                let offers = Arc::new(Offers::default());
                offers.offer("f", &source);
                serve(&network, &offers, |_| {});
                let b = network.transport("b");
                let fault = Arc::new(match seed {
                    None => FaultFs::new(Arc::new(RealFs)),
                    Some(seed) => FaultFs::with_partial_dir_entries(Arc::new(RealFs), seed),
                });
                match (op, point) {
                    (Some((op, nth)), _) => fault.crash_at(op, nth),
                    (_, Some(point)) => fault.arm_crash_point(point),
                    _ => unreachable!(),
                }
                let fs: Arc<dyn Fs> = Arc::clone(&fault) as _;
                let copied = paused(fetch(&fs, &*b, "a", "f", (&hash, file.len() as u64), &to));
                let what = format!("cut at {op:?} {point:?}, seed {seed:?}: {copied:?}");
                assert!(
                    matches!(copied, Err(CopyError::Fs(FsError::Crashed))),
                    "{what}"
                );
                let fs = fault.recover();
                left.extend(names(dir.path()).into_iter().filter(|n| n != "source"));
                // Whole, or not there: never a part of it.
                match std::fs::read(&to) {
                    Ok(copy) => assert!(copy == file, "{what}"),
                    Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::NotFound, "{what}"),
                }
                // Made again, whole, its `.tmp` gone.
                paused(fetch(&fs, &*b, "a", "f", (&hash, file.len() as u64), &to)).unwrap();
                assert!(std::fs::read(&to).unwrap() == file, "{what}");
                assert_eq!(names(dir.path()), ["copy", "source"], "{what}");
            }
        }
        assert_eq!(Vec::from_iter(left), ["copy", "copy.tmp"]);
    }

    #[test]
    fn a_node_serves_the_files_it_offers_beside_its_raft_group() {
        let dir = tempfile::tempdir().unwrap();
        let (source, to) = (dir.path().join("source"), dir.path().join("copy"));
        let file = bytes(CHUNK_BYTES + 1);
        std::fs::write(&source, &file).unwrap();
        let network = InMemoryNetwork::new(1, Faults::default());
        let key = Some(blake3::hash(b"the cluster key"));
        let cluster = Cluster {
            network: network.keyed(key),
            key,
            offers: Arc::default(),
        };
        let addr = NodeAddr {
            api: None,
            api_address: None,
            cluster: Some("a".into()),
            release: None,
        };
        let fs: Arc<dyn Fs> = Arc::new(RealFs);
        let node = dir.path().join("node");
        let store = CatalogStore::open(Arc::clone(&fs), &node, addr, cluster.clone()).unwrap();
        cluster.offers.offer("f", &source);
        let b = network.keyed(key).transport("b");
        paused(fetch(
            &fs,
            &*b,
            "a",
            "f",
            (&hash(&file), file.len() as u64),
            &to,
        ))
        .unwrap();
        assert_eq!(std::fs::read(&to).unwrap(), file);
        // The Raft group it serves beside answers as before.
        assert_eq!(store.snapshot().nodes.len(), 1);
    }
}
