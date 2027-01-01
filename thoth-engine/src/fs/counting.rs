//! [`CountingFs`]: what the engine reads and appends through its [`Fs`], per file kind and
//! thread group, as counters. Logical bytes: page-cache hits count, and fjall's PK directory,
//! which does its own I/O, is not counted.
use super::{Fs, FsError, FsFile};
use metrics::Counter;
use std::cell::Cell;
use std::path::Path;
use std::sync::Arc;

/// Bytes read by `FsFile::read_at`, labelled `kind` ([`KINDS`]) and `group` (counter).
pub const READ_BYTES: &str = "thoth_fs_read_bytes_total";
/// `FsFile::read_at` calls, labelled as [`READ_BYTES`] (counter).
pub const READS: &str = "thoth_fs_reads_total";
/// Bytes appended by `FsFile::append`, labelled as [`READ_BYTES`] (counter).
pub const WRITTEN_BYTES: &str = "thoth_fs_written_bytes_total";

/// File kinds, by name: Packs and their block directories, the active and sealing logs,
/// Projections (field and vector), Rowsets, index files (text, filter, IVF lists), Codebooks,
/// tombstone runs, manifests, the text and IVF builds' spill runs, and everything else.
pub const KINDS: [&str; 15] = [
    "pack",
    "pack_dir",
    "log",
    "projection",
    "vector_projection",
    "rowset",
    "text_index",
    "filter_index",
    "ivf_lists",
    "codebook",
    "tombstone_run",
    "manifest",
    "text_spill",
    "ivf_spill",
    "other",
];

/// The kind ([`KINDS`]) of the file at `path`, staged (`.tmp`) or in place. A file keeps the
/// kind of the name it was opened under: the active log, staged as `active.log.next`, renamed
/// to `sealing.log` and sealed into a Pack in place, is `log` through its writer's handle.
pub fn kind_of(path: &Path) -> &'static str {
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    if name.ends_with("-ivf-spill.tmp") {
        return "ivf_spill";
    }
    if name.ends_with("-spill.tmp") {
        return "text_spill";
    }
    let name = name.strip_suffix(".tmp").unwrap_or(name);
    let name = name.strip_suffix(".next").unwrap_or(name);
    if name.starts_with("MANIFEST-") || name == "CURRENT" {
        return "manifest";
    }
    match name.rsplit_once(['.', '-']).map_or("", |(_, ext)| ext) {
        "pack" => "pack",
        "dir" => "pack_dir",
        "log" => "log",
        "col" => "projection",
        "vec" => "vector_projection",
        "map" => "rowset",
        "bm25" => "text_index",
        "eq" | "num" => "filter_index",
        "lists" => "ivf_lists",
        "cbk" => "codebook",
        "tsr" => "tombstone_run",
        _ => "other",
    }
}

/// Thread groups, the `group` label, with the thread-name prefix of each but the first and
/// the last. `search` is by search turn, not by name ([`group`]).
const GROUPS: [(&str, &str); 8] = [
    ("search", ""),
    ("derived", "thoth-derived"),
    ("compaction", "thoth-compaction"),
    ("log", "thoth-log-"),
    ("seal", "thoth-seal-"),
    ("visibility", "thoth-visibility"),
    ("trainer", "thoth-trainer"),
    ("other", ""),
];
const SEARCH: usize = 0;
const OTHER: usize = GROUPS.len() - 1;

fn group_named(name: &str) -> usize {
    (1..OTHER)
        .find(|&g| name.starts_with(GROUPS[g].1))
        .unwrap_or(OTHER)
}

thread_local! {
    static NAMED: usize = group_named(std::thread::current().name().unwrap_or(""));
    static LENT: Cell<Option<usize>> = const { Cell::new(None) };
}

/// The group the calling thread's I/O is charged to: `search` inside a search's turn
/// (`crate::cores`), else the group [`lend`] lent it, else its name's.
pub(crate) fn group() -> usize {
    if crate::cores::searching() {
        return SEARCH;
    }
    LENT.get().unwrap_or_else(|| NAMED.with(|g| *g))
}

/// Runs `f` with this thread's I/O charged to `group`: a rerank reader's work for its caller.
pub(crate) fn lend<R>(group: usize, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<usize>);
    impl Drop for Restore {
        fn drop(&mut self) {
            LENT.set(self.0);
        }
    }
    let _restore = Restore(LENT.replace(Some(group)));
    f()
}

/// Runs `f` with this thread's I/O charged to `search`: a search's reads outside its turn,
/// as the Server's fetch of the hits.
pub fn for_search<R>(f: impl FnOnce() -> R) -> R {
    lend(SEARCH, f)
}

type ByGroupKind = [[Counter; KINDS.len()]; GROUPS.len()];

struct Counters {
    read_bytes: ByGroupKind,
    reads: ByGroupKind,
    written_bytes: ByGroupKind,
}

/// An [`Fs`] that counts every read and append, by the file's kind and the calling thread's
/// group, into counters registered when it is made: no registry lookup per read.
pub struct CountingFs {
    inner: Arc<dyn Fs>,
    counters: Arc<Counters>,
}

impl CountingFs {
    /// Registers the counters with the recorder current on this thread.
    pub fn new(inner: Arc<dyn Fs>) -> Self {
        let family = |name: &'static str| -> ByGroupKind {
            std::array::from_fn(|g| {
                std::array::from_fn(
                    |k| metrics::counter!(name, "kind" => KINDS[k], "group" => GROUPS[g].0),
                )
            })
        };
        let counters = Counters {
            read_bytes: family(READ_BYTES),
            reads: family(READS),
            written_bytes: family(WRITTEN_BYTES),
        };
        Self {
            inner,
            counters: Arc::new(counters),
        }
    }

    fn wrap(&self, file: Box<dyn FsFile>, path: &Path) -> Box<dyn FsFile> {
        let kind = kind_of(path);
        Box::new(CountingFile {
            inner: file,
            counters: Arc::clone(&self.counters),
            kind: KINDS.iter().position(|k| *k == kind).expect("a kind"),
        })
    }
}

impl Fs for CountingFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.wrap(self.inner.create(path)?, path))
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.wrap(self.inner.open(path)?, path))
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.wrap(self.inner.open_append(path)?, path))
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        self.inner.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        self.inner.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        self.inner.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        self.inner.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        self.inner.sync_dir(dir)
    }
    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        self.inner.crash_point(name)
    }
    fn available(&self, path: &Path) -> Result<u64, FsError> {
        self.inner.available(path)
    }
    fn size(&self, path: &Path) -> Result<u64, FsError> {
        self.inner.size(path)
    }
}

struct CountingFile {
    inner: Box<dyn FsFile>,
    counters: Arc<Counters>,
    /// Index in [`KINDS`].
    kind: usize,
}

impl FsFile for CountingFile {
    fn len(&self) -> u64 {
        self.inner.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.inner.append(buf)?;
        self.counters.written_bytes[group()][self.kind].increment(buf.len() as u64);
        Ok(())
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.inner.read_at(offset, buf)?;
        let g = group();
        self.counters.read_bytes[g][self.kind].increment(buf.len() as u64);
        self.counters.reads[g][self.kind].increment(1);
        Ok(())
    }
    fn will_need(&self, offset: u64, len: u64) {
        self.inner.will_need(offset, len)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.inner.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.inner.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.inner.sync_all()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::RealFs;
    use crate::telemetry::Telemetry;

    #[test]
    fn files_are_classified_by_their_names() {
        for (path, want) in [
            ("d/docs/segments/doc-000012.pack", "pack"),
            ("d/docs/segments/doc-000012.dir.tmp", "pack_dir"),
            ("d/docs/active.log", "log"),
            ("d/docs/active.log.next", "log"),
            ("d/docs/sealing.log", "log"),
            (
                "d/derived/projections/f00001-01-09-g000004.col.tmp",
                "projection",
            ),
            ("d/derived/vectors/v00003-01-09.vec", "vector_projection"),
            ("d/derived/rowsets/rowset-000004.map.tmp", "rowset"),
            ("d/indexes/d1-s000004-bm25.tmp", "text_index"),
            ("d/indexes/d2-s000004-eq", "filter_index"),
            ("d/indexes/d2-s000004-num", "filter_index"),
            ("d/indexes/d3-s000004-ivf-v000001.lists", "ivf_lists"),
            ("d/indexes/cb-d000003-v000001.cbk.tmp", "codebook"),
            ("d/visibility/run-000002.tsr", "tombstone_run"),
            ("d/MANIFEST-000001", "manifest"),
            ("d/CURRENT.tmp", "manifest"),
            ("d/indexes/d1-s000004-spill.tmp", "text_spill"),
            ("d/indexes/d3-s000004-ivf-spill.tmp", "ivf_spill"),
            ("d/fields-000001.dict", "other"),
        ] {
            assert_eq!(kind_of(Path::new(path)), want, "{path}");
        }
    }

    #[test]
    fn io_is_charged_to_the_search_turn_else_the_lent_group_else_the_thread_name() {
        assert_eq!(group_named("thoth-compaction-3"), 2);
        assert_eq!(group_named("thoth-rerank-0"), OTHER);
        assert_eq!(group_named("tokio-runtime-worker"), OTHER);
        let telemetry = Telemetry::new();
        let dir = tempfile::tempdir().unwrap();
        let fs = Arc::new(telemetry.in_scope(|| CountingFs::new(Arc::new(RealFs))));
        let path = dir.path().join("doc-000001.pack");
        fs.create(&path).unwrap().append(&[7; 10]).unwrap();
        let read = |n: usize| fs.open(&path).unwrap().read_at(0, &mut vec![0; n]).unwrap();
        read(1);
        for_search(|| read(2));
        crate::cores::in_turn(|| lend(1, || read(3)));
        std::thread::scope(|s| {
            let derived = std::thread::Builder::new().name("thoth-derived".into());
            derived.spawn_scoped(s, || read(4)).unwrap();
        });
        let snap = telemetry.snapshot();
        let got = |name, group| snap.counter(name, &[("group", group), ("kind", "pack")]);
        assert_eq!(got(WRITTEN_BYTES, "other"), Some(10));
        assert_eq!(got(READ_BYTES, "other"), Some(1));
        assert_eq!(got(READ_BYTES, "search"), Some(5));
        assert_eq!(got(READS, "search"), Some(2));
        assert_eq!(got(READ_BYTES, "derived"), Some(4));
        assert_eq!(got(READ_BYTES, "trainer"), Some(0));
    }
}
