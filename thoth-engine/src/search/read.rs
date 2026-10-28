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

/// What the lexicon cache holds: a file's footer and directory, or one lexicon page.
pub(crate) enum Cached {
    Root {
        footer: IndexFooter,
        lexicon: Lexicon,
        numeric: NumericDirectory,
    },
    Page(LexiconPage),
}

impl HeapBytes for Cached {
    fn heap_bytes(&self) -> u64 {
        allocated(match self {
            Cached::Root {
                lexicon, numeric, ..
            } => lexicon.heap_bytes() + numeric.heap_bytes(),
            Cached::Page(p) => p.heap_bytes(),
        })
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
    root: Arc<Cached>,
}

impl IndexFile {
    pub fn open(
        fs: &dyn Fs,
        root_dir: &Path,
        rel: &str,
        expected: &Expected,
        cache: &Lru<(String, u32), Cached>,
    ) -> Result<Self, SearchError> {
        let path = root_dir.join(rel);
        let file = fs.open(&path)?;
        let root = cache.get_or_load(&(rel.to_owned(), ROOT), || {
            load_root(&*file, &path, expected)
        })?;
        Ok(Self {
            file,
            path,
            rel: rel.to_owned(),
            root,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn root(&self) -> (&IndexFooter, &Lexicon, &NumericDirectory) {
        match &*self.root {
            Cached::Root {
                footer,
                lexicon,
                numeric,
            } => (footer, lexicon, numeric),
            Cached::Page(_) => unreachable!("ROOT keys hold roots"),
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
        let mut buf = vec![0u8; len as usize];
        self.file
            .read_at(offset, &mut buf)
            .map_err(|e| short(&self.path, e))?;
        Ok(buf)
    }

    /// The term's entry, through its lexicon page.
    pub fn term(
        &self,
        key: &[u8],
        cache: &Lru<(String, u32), Cached>,
    ) -> Result<Option<TermEntry>, SearchError> {
        let (footer, lexicon, _) = self.root();
        let Some(i) = lexicon.page_for(key) else {
            return Ok(None);
        };
        let page = cache.get_or_load(&(self.rel.clone(), i as u32), || {
            let p = &lexicon.pages[i];
            let bytes = self.read(p.offset, p.len.into())?;
            lexicon
                .decode_page(i, &bytes, footer.rowset_len)
                .map(Cached::Page)
                .map_err(|e| corrupt(&self.path, e))
        })?;
        match &*page {
            Cached::Page(p) => Ok(p.get(key)),
            Cached::Root { .. } => unreachable!("page keys hold pages"),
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

fn load_root(file: &dyn FsFile, path: &Path, expected: &Expected) -> Result<Cached, SearchError> {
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
    Ok(Cached::Root {
        footer,
        lexicon,
        numeric,
    })
}
