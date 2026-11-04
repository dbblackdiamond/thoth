//! Reading derived files back, and staging new ones: write `.tmp`, sync, rename into place,
//! sync the directories, then publish.
use super::DerivedError;
use crate::fs::{Fs, FsError, FsFile};
use crate::log::read::ProjectionIndex;
use crate::log::Shared;
use crate::manifest::{rowset_path, ManifestStore, ProjectionChunk, RowsetInfo, Staged};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use thoth_format::{
    DocKey, FieldIndex, FieldProjection, FieldRow, FileHeader, FileKind, FormatError, RowError,
    RowsetFooter, RowsetVerifier, VectorIndex, VectorProjection, VectorRowBuf,
};

/// Reads the derived files a manifest references.
#[derive(Clone)]
pub struct DerivedFiles {
    pub(crate) fs: Arc<dyn Fs>,
    pub(crate) root: PathBuf,
    /// Bytes per read when streaming a Rowset.
    pub(crate) read_chunk: usize,
    /// For the Engine's Projection cache. Weak, so a closed Shard's state is never kept alive,
    /// and held through each row read, so the close's release always follows its inserts.
    pub(crate) shared: Weak<Shared>,
}

fn corrupt(path: &Path, error: FormatError) -> DerivedError {
    DerivedError::Corrupt {
        path: path.to_owned(),
        error,
    }
}

impl DerivedFiles {
    fn read_all(&self, rel: &str) -> Result<(PathBuf, Vec<u8>), DerivedError> {
        let path = self.root.join(rel);
        let file = self.fs.open(&path)?;
        let mut buf = vec![0u8; file.len() as usize];
        file.read_at(0, &mut buf)?;
        Ok((path, buf))
    }

    /// Field `field`'s Projection over `chunk`, `None` when no Put of the chunk has the field.
    /// Decodes the whole file: for scans. One row at a time is [`Self::field_row`].
    pub fn field(
        &self,
        chunk: &ProjectionChunk,
        field: u16,
    ) -> Result<Option<FieldProjection>, DerivedError> {
        if !chunk.fields.contains(&field) {
            return Ok(None);
        }
        let (path, buf) = self.read_all(&chunk.field_path(field))?;
        let p = FieldProjection::decode(&buf).map_err(|e| corrupt(&path, e))?;
        let range = (p.header.first_seq, p.last_seq, p.field_id, p.first_put_seq);
        if range != (chunk.first_seq, chunk.last_seq, field, chunk.first_put_seq) {
            return Err(corrupt(
                &path,
                FormatError::Malformed("names another chunk or field"),
            ));
        }
        Ok(Some(p))
    }

    /// Field `field` in the Put at `put_seq` of `chunk`, `None` when that Put lacks it (or is
    /// not a Put of the chunk). Reads in place through the Engine's Projection cache.
    pub fn field_row(
        &self,
        chunk: &ProjectionChunk,
        field: u16,
        put_seq: u64,
    ) -> Result<Option<FieldRow>, DerivedError> {
        if !chunk.fields.contains(&field) {
            return Ok(None);
        }
        self.row(
            chunk,
            0,
            field,
            &chunk.field_path(field),
            |file, granule| {
                let mut buf = vec![0u8; file.len() as usize];
                file.read_at(0, &mut buf).map_err(RowError::Read)?;
                Ok(ProjectionIndex::Field(FieldIndex::verify(&buf, granule)?))
            },
            |index, read| match index {
                ProjectionIndex::Field(i) => i.row(put_seq, read),
                ProjectionIndex::Vector(_) => unreachable!("keyed by kind"),
            },
        )
    }

    /// Vector field `field`'s row for the Put at `put_seq` of `chunk`, `None` when it has
    /// none. Reads in place through the Engine's Projection cache; a miss reads only the
    /// file's header and meta, never its rows. A present row's length is 4 times the chunk's
    /// dimensions.
    pub fn vector_row(
        &self,
        chunk: &ProjectionChunk,
        field: u16,
        put_seq: u64,
    ) -> Result<Option<VectorRowBuf>, DerivedError> {
        if !chunk.vector_fields.contains(&field) {
            return Ok(None);
        }
        self.row(
            chunk,
            1,
            field,
            &chunk.vector_path(field),
            |file, _| {
                let index = VectorIndex::read(file.len(), |at, buf| file.read_at(at, buf))?;
                Ok(ProjectionIndex::Vector(index))
            },
            |index, read| match index {
                ProjectionIndex::Vector(i) => i.row(put_seq, read),
                ProjectionIndex::Field(_) => unreachable!("keyed by kind"),
            },
        )
    }

    /// A row of the Projection at `rel`: the cached index (`load` reads it from the open file
    /// and the read granule on a miss), then a positioned read. A file whose length or checked
    /// bytes differ from the loaded one drops the index and fails the read as corrupt; the
    /// next read loads the index again.
    ///
    /// shortcut: opens the file for every row; cache the handle like Pack handles if
    /// reranking shows the open.
    fn row<T>(
        &self,
        chunk: &ProjectionChunk,
        kind: u64,
        field: u16,
        rel: &str,
        load: impl Fn(&dyn FsFile, usize) -> Result<ProjectionIndex, RowError<FsError>>,
        read_row: impl FnOnce(
            &ProjectionIndex,
            &mut dyn FnMut(u64, &mut [u8]) -> Result<(), FsError>,
        ) -> Result<Option<T>, RowError<FsError>>,
    ) -> Result<Option<T>, DerivedError> {
        let shared = self.shared.upgrade().ok_or(DerivedError::Closed)?;
        let (cache, tag, granule) = shared.projection_cache();
        // A rebuild of the same Seqs is another file: its generation (a Segment id, far below
        // 2^47) shares the last word with the kind and field.
        let key = (
            tag,
            chunk.first_seq,
            chunk.generation << 17 | kind << 16 | u64::from(field),
        );
        let path = self.root.join(rel);
        let file = self.fs.open(&path)?;
        let load = || {
            let index = load(&*file, granule).map_err(|e| match e {
                RowError::Read(e) => DerivedError::from(e),
                RowError::Format(e) => corrupt(&path, e),
            })?;
            let (first_seq, last_seq, field_id, first_put_seq) = match &index {
                ProjectionIndex::Field(i) => {
                    (i.header.first_seq, i.last_seq, i.field_id, i.first_put_seq)
                }
                ProjectionIndex::Vector(i) => {
                    (i.header.first_seq, i.last_seq, i.field_id, i.first_put_seq)
                }
            };
            if (first_seq, last_seq, field_id, first_put_seq)
                != (chunk.first_seq, chunk.last_seq, field, chunk.first_put_seq)
            {
                return Err(corrupt(
                    &path,
                    FormatError::Malformed("names another chunk or field"),
                ));
            }
            Ok::<_, DerivedError>(Box::new(index))
        };
        let mut index = cache.get_or_load(&key, load)?;
        // Keyed by first_seq alone to keep keys small: another chunk from the same Seq is
        // another file.
        if index.last_seq() != chunk.last_seq {
            cache.retain(|k| *k != key);
            index = cache.get_or_load(&key, load)?;
        }
        let result = if file.len() != index.file_len() {
            Err(RowError::Format(FormatError::Malformed(
                "Projection changed since it was verified",
            )))
        } else {
            read_row(&index, &mut |offset, buf| file.read_at(offset, buf))
        };
        match result {
            Ok(row) => Ok(row),
            Err(RowError::Read(e)) => Err(e.into()),
            Err(RowError::Format(e)) => {
                cache.retain(|k| *k != key);
                Err(corrupt(&path, e))
            }
        }
    }

    /// Vector field `field`'s raw rows over `chunk`, `None` when no Put of the chunk has it.
    pub fn vectors(
        &self,
        chunk: &ProjectionChunk,
        field: u16,
    ) -> Result<Option<VectorProjection>, DerivedError> {
        if !chunk.vector_fields.contains(&field) {
            return Ok(None);
        }
        let (path, buf) = self.read_all(&chunk.vector_path(field))?;
        let v = VectorProjection::decode(&buf).map_err(|e| corrupt(&path, e))?;
        let range = (v.header.first_seq, v.last_seq, v.field_id, v.first_put_seq);
        if range != (chunk.first_seq, chunk.last_seq, field, chunk.first_put_seq) {
            return Err(corrupt(
                &path,
                FormatError::Malformed("names another chunk or field"),
            ));
        }
        Ok(Some(v))
    }

    /// Opens a Rowset the manifest lists, checking it is the one listed.
    pub fn rowset(&self, info: &RowsetInfo) -> Result<RowsetReader, DerivedError> {
        let r = self.open_rowset(info.rowset_id)?;
        let listed = (info.first_seq, info.last_seq, info.doc_keys);
        if (r.first_seq, r.footer.last_seq, r.footer.count) != listed {
            return Err(corrupt(
                &r.path,
                FormatError::Malformed("differs from the manifest"),
            ));
        }
        Ok(r)
    }

    pub(crate) fn open_rowset(&self, rowset_id: u64) -> Result<RowsetReader, DerivedError> {
        RowsetReader::open(
            &*self.fs,
            &self.root.join(rowset_path(rowset_id)),
            rowset_id,
            self.read_chunk,
        )
    }
}

/// A Rowset map read in place: positioned reads, never the whole file in memory.
pub struct RowsetReader {
    file: Box<dyn FsFile>,
    path: PathBuf,
    first_seq: u64,
    footer: RowsetFooter,
}

impl RowsetReader {
    /// Opens and verifies the whole file (CRC, order, counts), streaming `read_chunk` bytes at
    /// a time.
    fn open(
        fs: &dyn Fs,
        path: &Path,
        rowset_id: u64,
        read_chunk: usize,
    ) -> Result<Self, DerivedError> {
        let file = fs.open(path)?;
        let len = file.len();
        let mut head = [0u8; FileHeader::LEN];
        file.read_at(0, &mut head).map_err(|e| short(path, e))?;
        let header = FileHeader::decode(&head, FileKind::Rowset).map_err(|e| corrupt(path, e))?;
        let min = (FileHeader::LEN + RowsetFooter::LEN) as u64;
        if len < min {
            return Err(corrupt(
                path,
                FormatError::Truncated {
                    needed: min as usize,
                    available: len as usize,
                },
            ));
        }
        let end = len - RowsetFooter::LEN as u64;
        let mut v = RowsetVerifier::new(header.first_seq, header.origin_shard_id);
        let step = (read_chunk / DocKey::ENCODED_LEN).max(1) * DocKey::ENCODED_LEN;
        let mut buf = Vec::new();
        let mut pos = FileHeader::LEN as u64;
        while pos < end {
            let n = step.min((end - pos) as usize);
            buf.resize(n, 0);
            file.read_at(pos, &mut buf)?;
            v.feed(&buf).map_err(|e| corrupt(path, e))?;
            pos += n as u64;
        }
        let mut tail = [0u8; RowsetFooter::LEN];
        file.read_at(end, &mut tail)?;
        let footer = v.finish(&tail).map_err(|e| corrupt(path, e))?;
        if footer.rowset_id != rowset_id {
            return Err(corrupt(
                path,
                FormatError::Malformed("names another Rowset"),
            ));
        }
        Ok(Self {
            file,
            path: path.to_owned(),
            first_seq: header.first_seq,
            footer,
        })
    }

    pub fn len(&self) -> u64 {
        self.footer.count
    }

    pub fn is_empty(&self) -> bool {
        self.footer.count == 0
    }

    pub fn doc_key(&self, ordinal: u32) -> Result<DocKey, DerivedError> {
        if u64::from(ordinal) >= self.footer.count {
            return Err(DerivedError::Inconsistent(format!(
                "ordinal {ordinal} beyond Rowset {} of {}",
                self.footer.rowset_id, self.footer.count
            )));
        }
        let mut b = [0u8; DocKey::ENCODED_LEN];
        let at = FileHeader::LEN as u64 + u64::from(ordinal) * DocKey::ENCODED_LEN as u64;
        self.file.read_at(at, &mut b)?;
        DocKey::decode(&b).map_err(|e| corrupt(&self.path, e))
    }

    /// The ordinal of `key`, by binary search over the sorted entries.
    pub fn ordinal_of(&self, key: DocKey) -> Result<Option<u32>, DerivedError> {
        let (mut lo, mut hi) = (0u64, self.footer.count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.doc_key(mid as u32)?.cmp(&key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(Some(mid as u32)),
            }
        }
        Ok(None)
    }

    /// Feeds `f` every DocKey in ordinal order, reading `chunk` bytes at a time.
    pub(crate) fn for_each(
        &self,
        chunk: usize,
        mut f: impl FnMut(DocKey) -> Result<(), DerivedError>,
    ) -> Result<(), DerivedError> {
        let step = (chunk / DocKey::ENCODED_LEN).max(1) * DocKey::ENCODED_LEN;
        let end = FileHeader::LEN as u64 + self.footer.count * DocKey::ENCODED_LEN as u64;
        let (mut pos, mut buf) = (FileHeader::LEN as u64, Vec::new());
        while pos < end {
            let n = step.min((end - pos) as usize);
            buf.resize(n, 0);
            self.file.read_at(pos, &mut buf)?;
            for c in buf.chunks_exact(DocKey::ENCODED_LEN) {
                f(DocKey::decode(c).map_err(|e| corrupt(&self.path, e))?)?;
            }
            pos += n as u64;
        }
        Ok(())
    }

    /// Every DocKey in ordinal order. Holds the whole Rowset: for tests and small Rowsets.
    pub fn doc_keys(&self) -> Result<Vec<DocKey>, DerivedError> {
        let mut buf = vec![0u8; self.footer.count as usize * DocKey::ENCODED_LEN];
        self.file.read_at(FileHeader::LEN as u64, &mut buf)?;
        buf.chunks_exact(DocKey::ENCODED_LEN)
            .map(|c| DocKey::decode(c).map_err(|e| corrupt(&self.path, e)))
            .collect()
    }
}

fn short(path: &Path, e: FsError) -> DerivedError {
    match e {
        FsError::Io(io) if io.kind() == std::io::ErrorKind::UnexpectedEof => corrupt(
            path,
            FormatError::Truncated {
                needed: FileHeader::LEN,
                available: 0,
            },
        ),
        other => other.into(),
    }
}

/// The files one build stages: each is written to `{path}.tmp` and synced, then all are
/// renamed into place and their directories synced. Staging guards keep GC off them until the
/// publish lands. Dropping it without [`Staging::commit`] removes the `.tmp` files.
pub(crate) struct Staging {
    fs: Arc<dyn Fs>,
    root: PathBuf,
    store: Arc<ManifestStore>,
    files: Vec<String>,
    guards: Vec<Staged>,
    committed: bool,
}

fn tmp(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(".tmp");
    PathBuf::from(s)
}

impl Staging {
    pub fn new(fs: Arc<dyn Fs>, root: PathBuf, store: Arc<ManifestStore>) -> Self {
        Self {
            fs,
            root,
            store,
            files: Vec::new(),
            guards: Vec::new(),
            committed: false,
        }
    }

    /// Creates `rel`'s staging file; the caller writes and syncs it.
    pub fn create(&mut self, rel: &str) -> Result<Box<dyn FsFile>, DerivedError> {
        self.guards.push(self.store.stage_files(&[rel.to_owned()]));
        self.files.push(rel.to_owned());
        let path = tmp(&self.root.join(rel));
        // A failed build whose cleanup did not finish may have left it; it was never committed.
        match self.fs.remove(&path) {
            Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
            other => other?,
        }
        Ok(self.fs.create(&path)?)
    }

    pub fn write_all(&mut self, rel: &str, bytes: &[u8]) -> Result<(), DerivedError> {
        let mut f = self.create(rel)?;
        f.append(bytes)?;
        f.sync_data()?;
        Ok(())
    }

    /// Renames every staged file into place and syncs their directories. The guards stay until
    /// the Staging drops, which the caller does after publishing.
    pub fn commit(&mut self) -> Result<(), DerivedError> {
        let fs = &*self.fs;
        let mut dirs = BTreeSet::new();
        for rel in &self.files {
            let path = self.root.join(rel);
            fs.rename(&tmp(&path), &path)?;
            dirs.insert(
                path.parent()
                    .expect("derived files sit in a directory")
                    .to_owned(),
            );
        }
        self.committed = true;
        fs.crash_point("derived.renamed")?;
        for d in dirs {
            fs.sync_dir(&d)?;
        }
        fs.crash_point("derived.dirs_synced")?;
        Ok(())
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        // Best effort: whatever stays behind is removed when the next Deriver starts.
        for rel in &self.files {
            match self.fs.remove(&tmp(&self.root.join(rel))) {
                Ok(()) | Err(FsError::Crashed) => {}
                Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => tracing::warn!(%error, rel, "removing a staged derived file failed"),
            }
        }
    }
}
