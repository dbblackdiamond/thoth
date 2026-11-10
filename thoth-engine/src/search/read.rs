//! Index files read in place: the footer and directory once per file, lexicon pages on demand,
//! both through the lexicon cache; postings blocks, bitmaps and numeric blocks by positioned
//! reads. Every piece is verified as it is read.
use super::SearchError;
use crate::fs::{Fs, FsError, FsFile};
use crate::log::cache::{allocated, HeapBytes, Lru};
use crate::log::read::Caches;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thoth_format::{
    FileHeader, FileKind, FormatError, IndexFooter, Lexicon, LexiconPage, NumericDirectory,
    TermEntry,
};

/// The Engine's lexicon cache, index files' roots and pages by `(cache tag, file, page)`, and
/// its filter cache, numeric filters' matches by `(cache tag, file and bounds, MATCHES)`.
pub(crate) type LexiconCache = Lru<(u64, String, u32), Cached>;

/// What a lexicon entry's wide key and value add to the cache's flat `ENTRY_BYTES`: 1035 B per
/// entry by `size_of` (a unit test recomputes it) against 768.
pub(crate) const LEXICON_ENTRY_EXTRA: u64 = 320;

/// What the lexicon and filter caches hold, with the bytes of the `String` it is keyed by.
pub(crate) struct Cached {
    part: Part,
    key_bytes: u64,
}

/// A file's footer and directory, one lexicon page, or a filter's matches in the file's
/// Segment, serialized.
enum Part {
    Root {
        footer: IndexFooter,
        lexicon: Lexicon,
        numeric: NumericDirectory,
    },
    Page(LexiconPage),
    Matches(Vec<u8>),
}

impl HeapBytes for Cached {
    /// Every allocation by [`allocated`] size: the key, the directory's vectors and each
    /// first key, the page's keys, key ends and entries, or the matches' bytes; and
    /// [`LEXICON_ENTRY_EXTRA`].
    fn heap_bytes(&self) -> u64 {
        LEXICON_ENTRY_EXTRA
            + self.key_bytes
            + match &self.part {
                Part::Root {
                    lexicon, numeric, ..
                } => {
                    let keys: u64 = lexicon
                        .pages
                        .iter()
                        .map(|p| allocated(p.first_key.capacity()))
                        .sum();
                    let pages =
                        lexicon.pages.capacity() * std::mem::size_of::<thoth_format::PageRef>();
                    keys + allocated(pages) + allocated(numeric.heap_bytes())
                }
                Part::Page(p) => p.allocations().into_iter().map(allocated).sum(),
                Part::Matches(m) => allocated(m.capacity()),
            }
    }
}

fn cached(part: Part, key: &str) -> Cached {
    Cached {
        part,
        // The cache holds the key twice: in its map and in its use order.
        key_bytes: 2 * allocated(key.len()),
    }
}

/// Key of a file's footer and directory in the cache; pages use their index.
const ROOT: u32 = u32::MAX;
/// Key of a filter's matches, beside the file and predicate.
const MATCHES: u32 = u32::MAX - 1;

/// Blocks an evaluation must read beyond for its matches to be cached: a one-block predicate
/// costs ~0.4 ms at 10M rows, not worth a slot; a 10% one reads hundreds, tens of ms (1nh).
pub(crate) const CACHE_MIN_BLOCKS: usize = 8;

/// The matches of the predicate `key` names (with its index file, so its Segment and
/// definition), from the filter cache or by `load`, which also returns the numeric blocks it
/// read, then cached if those were more than [`CACHE_MIN_BLOCKS`]. A Segment's files never
/// change, so an entry is exact until it ages out; the Shard's close releases it.
pub(crate) fn matches(
    cache: &LexiconCache,
    tag: u64,
    mut key: String,
    load: impl FnOnce() -> Result<(roaring::RoaringBitmap, usize), SearchError>,
) -> Result<roaring::RoaringBitmap, SearchError> {
    key.shrink_to_fit();
    let key = (tag, key, MATCHES);
    if let Some(c) = cache.get(&key) {
        let Part::Matches(m) = &c.part else {
            unreachable!("match keys hold matches")
        };
        return Ok(roaring::RoaringBitmap::deserialize_unchecked_from(&m[..])
            .expect("serialized by this process"));
    }
    let (b, blocks) = load()?;
    if blocks <= CACHE_MIN_BLOCKS {
        return Ok(b);
    }
    let mut m = Vec::with_capacity(b.serialized_size());
    b.serialize_into(&mut m).expect("a Vec takes every write");
    let c = cached(Part::Matches(m), &key.1);
    cache.put(key, Arc::new(c));
    Ok(b)
}

pub(crate) fn corrupt(path: &Path, error: FormatError) -> SearchError {
    SearchError::Corrupt {
        path: path.to_owned(),
        error,
    }
}

/// What the manifest says an index file must be.
pub(crate) struct Expected {
    pub kind: FileKind,
    pub header: FileHeader,
    pub field_id: u16,
    pub rowset_id: u64,
    pub rowset_len: u64,
}

/// One open index file.
pub(crate) struct IndexFile {
    /// From the Engine's index handle cache (P6): kept open across queries until evicted, the
    /// Shard closes, or GC finds the committed manifest no longer names the file.
    file: Arc<Box<dyn FsFile>>,
    path: PathBuf,
    rel: String,
    /// The Shard's tag in the lexicon cache.
    tag: u64,
    root: Arc<Cached>,
}

impl IndexFile {
    pub fn open(
        fs: &dyn Fs,
        root_dir: &Path,
        rel: &str,
        expected: &Expected,
        caches: &Caches,
        tag: u64,
    ) -> Result<Self, SearchError> {
        let path = root_dir.join(rel);
        // Published index files never change (B7); GC closes the handles of dropped ones (P6).
        let file = (caches.index_handles).get_or_load(&(tag, rel.to_owned()), || {
            Ok::<_, SearchError>(fs.open(&path)?)
        })?;
        let root = caches
            .lexicons
            .get_or_load(&(tag, rel.to_owned(), ROOT), || {
                load_root(&**file, &path, expected).map(|part| cached(part, rel))
            })?;
        Ok(Self {
            file,
            path,
            rel: rel.to_owned(),
            tag,
            root,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn root(&self) -> (&IndexFooter, &Lexicon, &NumericDirectory) {
        match &self.root.part {
            Part::Root {
                footer,
                lexicon,
                numeric,
            } => (footer, lexicon, numeric),
            _ => unreachable!("ROOT keys hold roots"),
        }
    }

    pub fn footer(&self) -> &IndexFooter {
        self.root().0
    }

    pub fn numeric(&self) -> &NumericDirectory {
        self.root().2
    }

    /// The bytes `[offset, offset + len)`, which the file's verified structure locates.
    pub fn read(&self, offset: u64, len: u64) -> Result<Vec<u8>, SearchError> {
        let mut buf = Vec::new();
        self.read_into(offset, len, &mut buf)?;
        Ok(buf)
    }

    /// [`Self::read`] into `buf`, resized to `len`.
    pub fn read_into(&self, offset: u64, len: u64, buf: &mut Vec<u8>) -> Result<(), SearchError> {
        buf.resize(len as usize, 0);
        self.file
            .read_at(offset, buf)
            .map_err(|e| short(&self.path, e))
    }

    /// The term's entry, through its lexicon page.
    pub fn term(&self, key: &[u8], cache: &LexiconCache) -> Result<Option<TermEntry>, SearchError> {
        let (_, lexicon, _) = self.root();
        let Some(i) = lexicon.page_for(key) else {
            return Ok(None);
        };
        let page = cache.get_or_load(&(self.tag, self.rel.clone(), i as u32), || {
            let p = &lexicon.pages[i];
            let bytes = self.read(p.offset, p.len.into())?;
            lexicon
                .decode_page(i, &bytes)
                .map(|p| cached(Part::Page(p), &self.rel))
                .map_err(|e| corrupt(&self.path, e))
        })?;
        match &page.part {
            Part::Page(p) => Ok(p.get(key)),
            _ => unreachable!("page keys hold pages"),
        }
    }
}

fn short(path: &Path, e: FsError) -> SearchError {
    match e {
        FsError::Io(io) if io.kind() == std::io::ErrorKind::UnexpectedEof => corrupt(
            path,
            FormatError::Malformed("index file shorter than its structure"),
        ),
        other => other.into(),
    }
}

/// A file's footer and directory checked against `expected`, outside the lexicon cache: for a
/// merge, which reads each input once.
pub(crate) fn root(
    file: &dyn FsFile,
    path: &Path,
    expected: &Expected,
) -> Result<(IndexFooter, Lexicon, NumericDirectory), SearchError> {
    match load_root(file, path, expected)? {
        Part::Root {
            footer,
            lexicon,
            numeric,
        } => Ok((footer, lexicon, numeric)),
        _ => unreachable!("a root is loaded"),
    }
}

fn load_root(file: &dyn FsFile, path: &Path, expected: &Expected) -> Result<Part, SearchError> {
    let len = file.len();
    let min = (FileHeader::LEN + IndexFooter::LEN) as u64;
    if len < min {
        return Err(corrupt(
            path,
            FormatError::Truncated {
                needed: min as usize,
                available: len as usize,
            },
        ));
    }
    let mut head = [0u8; FileHeader::LEN];
    file.read_at(0, &mut head).map_err(|e| short(path, e))?;
    let header = FileHeader::decode(&head, expected.kind).map_err(|e| corrupt(path, e))?;
    if header != expected.header {
        return Err(corrupt(
            path,
            FormatError::Malformed("index file names another Shard or Segment"),
        ));
    }
    let mut tail = [0u8; IndexFooter::LEN];
    file.read_at(len - IndexFooter::LEN as u64, &mut tail)
        .map_err(|e| short(path, e))?;
    let footer = IndexFooter::decode(&tail, len, expected.kind).map_err(|e| corrupt(path, e))?;
    if (footer.field_id, footer.rowset_id, footer.rowset_len)
        != (expected.field_id, expected.rowset_id, expected.rowset_len)
    {
        return Err(corrupt(
            path,
            FormatError::Malformed("index file names another field or Rowset"),
        ));
    }
    let mut dir = vec![0u8; footer.dir_len as usize];
    file.read_at(footer.dir_offset, &mut dir)
        .map_err(|e| short(path, e))?;
    let (lexicon, numeric) = if expected.kind == FileKind::NumericIndex {
        let n = NumericDirectory::decode(&dir, &footer).map_err(|e| corrupt(path, e))?;
        (Lexicon::default(), n)
    } else {
        let l = Lexicon::decode(&dir, &footer).map_err(|e| corrupt(path, e))?;
        (l, NumericDirectory::default())
    };
    Ok(Part::Root {
        footer,
        lexicon,
        numeric,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use thoth_format::{encode_bitmap, encode_term_index};

    /// A one-page equality index over `keys`, with its lexicon and page decoded.
    fn index(keys: &[&[u8]]) -> (IndexFooter, Lexicon, LexiconPage) {
        let header = FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 3,
            pack_id: 0,
            first_seq: 1,
            block_codec: 0,
        };
        let footer = IndexFooter {
            field_id: 2,
            rowset_id: 1,
            rowset_len: 4,
            doc_count: 4,
            ..Default::default()
        };
        let one = encode_bitmap(&[1u32].into_iter().collect(), 4).unwrap();
        let terms: Vec<(&[u8], &thoth_format::TermPayload)> =
            keys.iter().map(|k| (*k, &one)).collect();
        let bytes = encode_term_index(FileKind::EqualityIndex, header, footer, 1, &terms).unwrap();
        let f = IndexFooter::decode(
            &bytes[bytes.len() - IndexFooter::LEN..],
            bytes.len() as u64,
            FileKind::EqualityIndex,
        )
        .unwrap();
        let lexicon =
            Lexicon::decode(&bytes[f.dir_offset as usize..][..f.dir_len as usize], &f).unwrap();
        let p = &lexicon.pages[0];
        let page = lexicon
            .decode_page(0, &bytes[p.offset as usize..][..p.len as usize])
            .unwrap();
        (f, lexicon, page)
    }

    #[test]
    fn cached_parts_are_charged_their_key_and_every_first_key() {
        let (footer, lexicon, page) = index(&[b"a", b"b"]);
        let short = "k";
        let long = "k".repeat(5000);
        let page_bytes = |key: &str| cached(Part::Page(index(&[b"a"]).2), key).heap_bytes();
        assert_eq!(
            page_bytes(&long) - page_bytes(short),
            2 * (allocated(5000) - allocated(1)),
            "the String key is charged, both copies"
        );
        let matches = |m: Vec<u8>| cached(Part::Matches(m), short).heap_bytes();
        assert_eq!(
            matches(Vec::with_capacity(5000)) - matches(Vec::new()),
            allocated(5000),
            "the matches' bytes are charged by capacity"
        );
        drop(page);
        // A page per term (page_bytes 1): two first keys, each its own allocation.
        let root = |l: Lexicon| {
            cached(
                Part::Root {
                    footer,
                    lexicon: l,
                    numeric: NumericDirectory::default(),
                },
                short,
            )
            .heap_bytes()
        };
        let long_key = vec![b'z'; 200];
        let (_, wide, _) = index(&[b"a", &long_key]);
        assert_eq!(lexicon.pages.len(), 2);
        assert_eq!(
            root(wide) - root(lexicon),
            allocated(200) - allocated(1),
            "each first key is charged"
        );
    }
}
