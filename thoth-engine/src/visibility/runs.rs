//! Tombstone run files: written through staging, read block by block, every block verified as
//! it is read.
use crate::derived::{DerivedError, Staging};
use crate::fs::{Fs, FsError, FsFile};
use crate::log::LogError;
use crate::manifest::{Manifest, TombstoneRun};
use roaring::RoaringTreemap;
use std::path::Path;
use thoth_format::{
    decode_tombstone_entries, FileHeader, FileKind, FormatError, IndexFooter, TombstoneBlockRef,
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

/// The header every run of the Shard `m` describes carries.
pub(crate) fn header(m: &Manifest) -> FileHeader {
    FileHeader {
        tenant_id: m.tenant_id,
        collection_id: m.collection_id,
        origin_shard_id: m.shard_id,
        pack_id: 0,
        first_seq: 0,
        block_codec: 0,
    }
}

/// Where a Shard's runs live and the header each must carry.
pub(crate) struct Runs<'a> {
    pub fs: &'a dyn Fs,
    pub root: &'a Path,
    pub header: FileHeader,
}

/// One open run: its file and verified directory.
pub(crate) struct RunFile {
    file: Box<dyn FsFile>,
    path: std::path::PathBuf,
    pub dir: TombstoneDirectory,
}

impl RunFile {
    /// Opens `run` and checks it is the run the manifest lists, of the Shard `expect` names.
    pub fn open(
        fs: &dyn Fs,
        root: &Path,
        expect: &FileHeader,
        run: &TombstoneRun,
    ) -> Result<Self, LogError> {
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
        let found =
            FileHeader::decode(&head, FileKind::Tombstones).map_err(|e| corrupt(&path, e))?;
        if found != *expect {
            return Err(corrupt(
                &path,
                FormatError::Malformed("tombstone run of another Shard"),
            ));
        }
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
        Ok(self.entries(b)?.into_iter().map(|(s, _)| s).collect())
    }

    /// The block's `(put_seq, killer)` entries (killer 0 outside a deferred run).
    pub fn entries(&self, b: &TombstoneBlockRef) -> Result<Vec<(u64, u64)>, LogError> {
        let mut bytes = vec![0u8; b.len as usize];
        self.file
            .read_at(b.offset, &mut bytes)
            .map_err(|e| short(&self.path, e))?;
        decode_tombstone_entries(&bytes, b).map_err(|e| corrupt(&self.path, e))
    }
}

impl Runs<'_> {
    fn open(&self, run: &TombstoneRun) -> Result<RunFile, LogError> {
        RunFile::open(self.fs, self.root, &self.header, run)
    }

    /// Feeds `run`'s `(put_seq, killer)` entries inside `[lo, hi]` to `f`, in put_seq order,
    /// reading only the blocks that overlap it (killer 0 outside a deferred run).
    pub fn entries(
        &self,
        run: &TombstoneRun,
        lo: u64,
        hi: u64,
        mut f: impl FnMut(u64, u64),
    ) -> Result<(), LogError> {
        if run.count == 0 || run.last < lo || run.first > hi {
            return Ok(());
        }
        let file = self.open(run)?;
        for b in file.dir.overlapping(lo, hi) {
            for (s, k) in file.entries(b)? {
                if (lo..=hi).contains(&s) {
                    f(s, k);
                }
            }
        }
        Ok(())
    }

    /// Every put_seq of `run`, and its entries that carry a killer (a deferred run's), in
    /// put_seq order: what the exclusion cache holds.
    pub fn load(&self, run: &TombstoneRun) -> Result<(RoaringTreemap, Vec<(u64, u64)>), LogError> {
        let (mut seqs, mut killed) = (RoaringTreemap::new(), Vec::new());
        if run.count == 0 {
            return Ok((seqs, killed));
        }
        let file = self.open(run)?;
        for b in &file.dir.blocks {
            let entries = file.entries(b)?;
            // Strictly increasing as decoded, so appended a block at a time: one insert per
            // put_seq made a load 2-3x slower at 20M (thoth-ng-gfl3).
            seqs.append(entries.iter().map(|e| e.0)).map_err(|_| {
                corrupt(
                    &file.path,
                    FormatError::Malformed("tombstone put_seqs out of order"),
                )
            })?;
            killed.extend(entries.into_iter().filter(|e| e.1 != 0));
        }
        Ok((seqs, killed))
    }

    /// Every put_seq of `runs`, merged in order without duplicates: what a consolidation
    /// writes.
    pub fn merged(
        &self,
        runs: &[&TombstoneRun],
    ) -> Result<impl Iterator<Item = Result<u64, LogError>>, LogError> {
        let files: Vec<RunFile> = runs
            .iter()
            .filter(|r| r.count > 0)
            .map(|r| self.open(r))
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
}

/// Stages a run of `(put_seq, killer)` entries (put_seqs strictly increasing) under
/// `run_id`; the killers are written only for a `deferred` run.
pub(crate) fn write(
    staging: &mut Staging,
    header: FileHeader,
    block_keys: u32,
    run_id: u64,
    entries: impl IntoIterator<Item = (u64, u64)>,
    deferred: bool,
    flush_at: usize,
) -> Result<TombstoneRun, DerivedError> {
    let mut run = TombstoneRun {
        run_id,
        count: 0,
        first: 0,
        last: 0,
    };
    let mut w = match deferred {
        true => TombstoneWriter::deferred(header, block_keys)?,
        false => TombstoneWriter::new(header, block_keys)?,
    };
    let mut file = staging.create(&run.path())?;
    let mut buf = w.header_bytes().to_vec();
    for (s, killer) in entries {
        match deferred {
            true => w.push_killed(s, killer, &mut buf)?,
            false => w.push(s, &mut buf)?,
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn header() -> FileHeader {
        FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 3,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        }
    }

    /// Writes `entries` as run `run_id` straight into `root` (no staging).
    fn write_run(root: &Path, run_id: u64, entries: &[(u64, u64)], block: u32) -> TombstoneRun {
        let deferred = entries[0].1 != 0;
        let mut w = match deferred {
            true => TombstoneWriter::deferred(header(), block).unwrap(),
            false => TombstoneWriter::new(header(), block).unwrap(),
        };
        let mut buf = w.header_bytes().to_vec();
        for &(s, k) in entries {
            match deferred {
                true => w.push_killed(s, k, &mut buf).unwrap(),
                false => w.push(s, &mut buf).unwrap(),
            }
        }
        let tail = w.finish(&mut buf).unwrap();
        buf.extend_from_slice(&tail);
        let run = TombstoneRun {
            run_id,
            count: entries.len() as u64,
            first: entries[0].0,
            last: entries[entries.len() - 1].0,
        };
        let path = root.join(run.path());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, buf).unwrap();
        run
    }

    /// What `Shared::load_run` built before `Runs::load`: one insert per put_seq.
    fn load_one_by_one(runs: &Runs, run: &TombstoneRun) -> (RoaringTreemap, Vec<(u64, u64)>) {
        let (mut seqs, mut killed) = (RoaringTreemap::new(), Vec::new());
        runs.entries(run, run.first, run.last, |s, k| {
            seqs.insert(s);
            if k != 0 {
                killed.push((s, k));
            }
        })
        .unwrap();
        (seqs, killed)
    }

    fn xorshift(mut x: u64) -> impl FnMut() -> u64 {
        move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        }
    }

    /// Sorted distinct put_seqs from `first`: dense stretches and long gaps, some across
    /// the 2^32 boundary of a treemap's bitmaps; with killers when `deferred`.
    fn random_entries(rnd: &mut impl FnMut() -> u64, n: usize, deferred: bool) -> Vec<(u64, u64)> {
        let mut s = 1 + rnd() % (1 << 33);
        (0..n)
            .map(|_| {
                s += match rnd() % 4 {
                    0 => 1 + rnd() % 200_000,
                    _ => 1 + rnd() % 8,
                };
                (s, if deferred { s + 1 + rnd() % 1000 } else { 0 })
            })
            .collect()
    }

    #[test]
    fn load_matches_one_insert_per_put_seq() {
        let dir = tempfile::tempdir().unwrap();
        let fs = crate::fs::RealFs;
        let runs = Runs {
            fs: &fs,
            root: dir.path(),
            header: header(),
        };
        let mut rnd = xorshift(0x9e37_79b9_7f4a_7c15);
        for run_id in 0..60u64 {
            let n = 1 + (rnd() % 20_000) as usize;
            let entries = random_entries(&mut rnd, n, run_id % 3 == 0);
            let run = write_run(dir.path(), run_id, &entries, 1 + (rnd() % 2000) as u32);
            let (seqs, killed) = runs.load(&run).unwrap();
            let (old_seqs, old_killed) = load_one_by_one(&runs, &run);
            assert_eq!(seqs, old_seqs);
            // The cache charge, and with it TooLarge, is the same.
            assert_eq!(seqs.serialized_size(), old_seqs.serialized_size());
            assert_eq!(killed, old_killed);
            assert_eq!(seqs.len(), n as u64);
        }
        let empty = TombstoneRun {
            run_id: 99,
            count: 0,
            first: 0,
            last: 0,
        };
        let (seqs, killed) = runs.load(&empty).unwrap();
        assert!(seqs.is_empty() && killed.is_empty());
    }

    /// `cargo test --release -p thoth-engine --lib time_load -- --ignored --nocapture`: a run
    /// the size of the direct base at 17.5M docs of the default soak (~4M of ~22M put_seqs).
    #[test]
    #[ignore]
    fn time_load() {
        let dir = tempfile::tempdir().unwrap();
        let fs = crate::fs::RealFs;
        let runs = Runs {
            fs: &fs,
            root: dir.path(),
            header: header(),
        };
        let mut rnd = xorshift(7);
        for n in [4_400_000u64, 1_000_000, 100_000] {
            let mut entries: Vec<(u64, u64)> =
                (0..n).map(|_| (1 + rnd() % 22_000_000, 0)).collect();
            entries.sort_unstable();
            entries.dedup_by_key(|e| e.0);
            let run = write_run(dir.path(), n, &entries, 1024);
            for _ in 0..3 {
                let t = Instant::now();
                let old = load_one_by_one(&runs, &run);
                let before = t.elapsed();
                let t = Instant::now();
                let new = runs.load(&run).unwrap();
                let after = t.elapsed();
                assert_eq!(old, new);
                eprintln!(
                    "{} entries: one by one {before:?}, load {after:?}",
                    run.count
                );
            }
        }
    }
}
