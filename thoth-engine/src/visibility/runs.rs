//! Tombstone run files: written through staging, read block by block, every block verified as
//! it is read.
use crate::derived::{DerivedError, Staging};
use crate::fs::{Fs, FsError, FsFile};
use crate::log::LogError;
use crate::manifest::{TombstoneRun, TombstoneSet};
use roaring::RoaringTreemap;
use std::path::Path;
use thoth_format::{
    decode_tombstone_block, FileHeader, FileKind, FormatError, IndexFooter, TombstoneBlockRef,
    TombstoneDirectory, TombstoneWriter,
};

fn corrupt(path: &Path, error: FormatError) -> LogError {
    LogError::Corrupt {
        path: path.to_owned(),
        offset: 0,
        error,
    }
}

fn short(path: &Path, e: FsError) -> LogError {
    match e {
        FsError::Io(io) if io.kind() == std::io::ErrorKind::UnexpectedEof => corrupt(
            path,
            FormatError::Malformed("tombstone run shorter than its structure"),
        ),
        other => other.into(),
    }
}

/// One open run: its file and verified directory.
pub(crate) struct RunFile {
    file: Box<dyn FsFile>,
    path: std::path::PathBuf,
    pub dir: TombstoneDirectory,
}

impl RunFile {
    /// Opens `run` and checks it is the run the manifest lists.
    pub fn open(fs: &dyn Fs, root: &Path, run: &TombstoneRun) -> Result<Self, LogError> {
        let path = root.join(run.path());
        let file = fs.open(&path)?;
        let len = file.len();
        let min = (FileHeader::LEN + IndexFooter::LEN) as u64;
        if len < min {
            return Err(corrupt(
                &path,
                FormatError::Truncated {
                    needed: min as usize,
                    available: len as usize,
                },
            ));
        }
        let mut head = [0u8; FileHeader::LEN];
        file.read_at(0, &mut head).map_err(|e| short(&path, e))?;
        FileHeader::decode(&head, FileKind::Tombstones).map_err(|e| corrupt(&path, e))?;
        let mut tail = [0u8; IndexFooter::LEN];
        file.read_at(len - IndexFooter::LEN as u64, &mut tail)
            .map_err(|e| short(&path, e))?;
        let footer =
            IndexFooter::decode(&tail, len, FileKind::Tombstones).map_err(|e| corrupt(&path, e))?;
        if footer.entry_count != run.count {
            return Err(corrupt(
                &path,
                FormatError::Malformed("tombstone run differs from the manifest"),
            ));
        }
        let mut dir = vec![0u8; footer.dir_len as usize];
        file.read_at(footer.dir_offset, &mut dir)
            .map_err(|e| short(&path, e))?;
        let dir = TombstoneDirectory::decode(&dir, &footer).map_err(|e| corrupt(&path, e))?;
        let bounds = (
            dir.blocks.first().map_or(0, |b| b.first),
            dir.blocks.last().map_or(0, |b| b.last),
        );
        if bounds != (run.first, run.last) {
            return Err(corrupt(
                &path,
                FormatError::Malformed("tombstone run differs from the manifest"),
            ));
        }
        Ok(Self { file, path, dir })
    }

    pub fn block(&self, b: &TombstoneBlockRef) -> Result<Vec<u64>, LogError> {
        let mut bytes = vec![0u8; b.len as usize];
        self.file
            .read_at(b.offset, &mut bytes)
            .map_err(|e| short(&self.path, e))?;
        decode_tombstone_block(&bytes, b).map_err(|e| corrupt(&self.path, e))
    }

    /// Whether the run holds `put_seq`: one block read at most.
    pub fn contains(&self, put_seq: u64) -> Result<bool, LogError> {
        match self.dir.overlapping(put_seq, put_seq).first() {
            Some(b) => Ok(self.block(b)?.binary_search(&put_seq).is_ok()),
            None => Ok(false),
        }
    }
}

/// Every put_seq of `sets` inside `[lo, hi]`.
pub(crate) fn collect(
    fs: &dyn Fs,
    root: &Path,
    sets: &[&TombstoneSet],
    lo: u64,
    hi: u64,
) -> Result<RoaringTreemap, LogError> {
    let mut out = RoaringTreemap::new();
    for run in sets.iter().flat_map(|s| s.files()) {
        if run.count == 0 || run.last < lo || run.first > hi {
            continue;
        }
        let f = RunFile::open(fs, root, run)?;
        for b in f.dir.overlapping(lo, hi) {
            out.extend(f.block(b)?.into_iter().filter(|s| (lo..=hi).contains(s)));
        }
    }
    Ok(out)
}

/// Whether any run of `set` holds `put_seq`.
pub(crate) fn contains(
    fs: &dyn Fs,
    root: &Path,
    set: &TombstoneSet,
    put_seq: u64,
) -> Result<bool, LogError> {
    for run in set.files() {
        if run.count > 0
            && (run.first..=run.last).contains(&put_seq)
            && RunFile::open(fs, root, run)?.contains(put_seq)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Stages a run of `put_seqs` (strictly increasing) under `run_id`.
pub(crate) fn write(
    staging: &mut Staging,
    header: FileHeader,
    block_keys: u32,
    run_id: u64,
    put_seqs: impl IntoIterator<Item = u64>,
    flush_at: usize,
) -> Result<TombstoneRun, DerivedError> {
    let mut run = TombstoneRun {
        run_id,
        count: 0,
        first: 0,
        last: 0,
    };
    let mut w = TombstoneWriter::new(header, block_keys)?;
    let mut file = staging.create(&run.path())?;
    let mut buf = w.header_bytes().to_vec();
    for s in put_seqs {
        w.push(s, &mut buf)?;
        if run.count == 0 {
            run.first = s;
        }
        run.last = s;
        run.count += 1;
        if buf.len() >= flush_at {
            file.append(&buf)?;
            buf.clear();
        }
    }
    let tail = w.finish(&mut buf)?;
    buf.extend_from_slice(&tail);
    file.append(&buf)?;
    file.sync_data()?;
    Ok(run)
}

/// Every put_seq of `runs`, merged in order without duplicates: what a consolidation writes.
pub(crate) fn merged(
    fs: &dyn Fs,
    root: &Path,
    runs: &[&TombstoneRun],
) -> Result<impl Iterator<Item = Result<u64, LogError>>, LogError> {
    let files: Vec<RunFile> = runs
        .iter()
        .filter(|r| r.count > 0)
        .map(|r| RunFile::open(fs, root, r))
        .collect::<Result<_, _>>()?;
    Ok(Merge {
        cursors: files
            .into_iter()
            .map(|f| Cursor {
                file: f,
                block: 0,
                keys: Vec::new(),
                at: 0,
            })
            .collect(),
        last: None,
    })
}

struct Cursor {
    file: RunFile,
    block: usize,
    keys: Vec<u64>,
    at: usize,
}

impl Cursor {
    /// The next key without consuming it.
    fn peek(&mut self) -> Result<Option<u64>, LogError> {
        while self.at == self.keys.len() {
            let Some(b) = self.file.dir.blocks.get(self.block) else {
                return Ok(None);
            };
            self.keys = self.file.block(b)?;
            self.block += 1;
            self.at = 0;
        }
        Ok(Some(self.keys[self.at]))
    }
}

/// A k-way merge over runs, one block per run held at a time.
struct Merge {
    cursors: Vec<Cursor>,
    last: Option<u64>,
}

impl Iterator for Merge {
    type Item = Result<u64, LogError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let mut best: Option<(usize, u64)> = None;
            for (i, c) in self.cursors.iter_mut().enumerate() {
                match c.peek() {
                    Err(e) => return Some(Err(e)),
                    Ok(Some(k)) if best.is_none_or(|(_, b)| k < b) => best = Some((i, k)),
                    Ok(_) => {}
                }
            }
            let (i, k) = best?;
            self.cursors[i].at += 1;
            if self.last != Some(k) {
                self.last = Some(k);
                return Some(Ok(k));
            }
        }
    }
}
