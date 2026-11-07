//! Index files read in place: the footer and directory once per file, lexicon pages on demand,
//! both through the lexicon cache; postings blocks, bitmaps and numeric blocks by positioned
//! reads. Every piece is verified as it is read.
use super::SearchError;
use crate::fs::{Fs, FsError, FsFile};
use crate::log::cache::{allocated, HeapBytes, Lru};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thoth_format::{
    FileHeader, FileKind, FormatError, IndexFooter, Lexicon, LexiconPage, NumericDirectory,
    TermEntry,
};

/// The Engine's lexicon cache: index files' roots and pages by `(cache tag, file, page)`.
pub(crate) type LexiconCache = Lru<(u64, String, u32), Cached>;

/// What a lexicon entry's wide key and value add to the cache's flat `ENTRY_BYTES`: 1035 B per
/// entry by `size_of` (a unit test recomputes it) against 768.
pub(crate) const LEXICON_ENTRY_EXTRA: u64 = 320;

/// What the lexicon cache holds, with the bytes of the `String` it is keyed by.
pub(crate) struct Cached {
    part: Part,
    key_bytes: u64,
}

/// A file's footer and directory, or one lexicon page.
enum Part {
    Root {
        footer: IndexFooter,
        lexicon: Lexicon,
        numeric: NumericDirectory,
    },
    Page(LexiconPage),
}

impl HeapBytes for Cached {
    /// Every allocation by [`allocated`] size: the key, the directory's vectors and each
    /// first key, or the page's fst and entries; and [`LEXICON_ENTRY_EXTRA`].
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
                // The fst and the entries: two allocations.
                Part::Page(p) => allocated(p.heap_bytes()) + allocated(1),
            }
    }
}

fn cached(part: Part, key: &str) -> Cached {
    Cached {
        part,
        key_bytes: allocated(key.len()),
    }
}

/// Key of a file's footer and directory in the cache; pages use their index.
const ROOT: u32 = u32::MAX;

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
    file: Box<dyn FsFile>,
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
        cache: &LexiconCache,
        tag: u64,
    ) -> Result<Self, SearchError> {
        let path = root_dir.join(rel);
        let file = fs.open(&path)?;
        let root = cache.get_or_load(&(tag, rel.to_owned(), ROOT), || {
            load_root(&*file, &path, expected).map(|part| cached(part, rel))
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
            Part::Page(_) => unreachable!("ROOT keys hold roots"),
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
            Part::Root { .. } => unreachable!("page keys hold pages"),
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
        Part::Page(_) => unreachable!("a root is loaded"),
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
            allocated(5000) - allocated(1),
            "the String key is charged"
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
