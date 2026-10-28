//! One Segment's IVF lists, built within the build's memory. Entries arrive in ordinal order,
//! so every list's entries are ascending in each spilled run and across runs: the file is each
//! list's pieces from run 1, run 2, ..., then from memory, copied without a merge.
use super::{lists_suffix, Definition, SKIPPED};
use crate::derived::{IndexBuildError, IndexOutput, SegmentBuild, SegmentIndexBuild};
use crate::fs::{FsError, FsFile};
use crate::manifest::INDEXES_DIR;
use std::sync::Arc;
use thoth_format::{Codebook, DocKey, FileHeader, IvfListsWriter, Put};

/// A run of entries spilled to a `.tmp` file, grouped by list.
struct Run {
    rel: String,
    file: Box<dyn FsFile>,
    /// Entries per list.
    counts: Vec<u32>,
}

pub(super) struct IvfBuild {
    index: Arc<Definition>,
    codebook: Arc<Codebook>,
    segment: SegmentBuild,
    /// Entries `(ordinal | code)` per list held in memory.
    lists: Vec<Vec<u8>>,
    /// Capacity of `lists`: spilled once it reaches half the build's memory.
    held: usize,
    runs: Vec<Run>,
}

fn failed(e: impl std::fmt::Display) -> IndexBuildError {
    IndexBuildError::Failed(e.to_string())
}

impl IvfBuild {
    pub fn new(index: Arc<Definition>, codebook: Arc<Codebook>, segment: &SegmentBuild) -> Self {
        Self {
            lists: vec![Vec::new(); codebook.nlist() as usize],
            index,
            codebook,
            segment: segment.clone(),
            held: 0,
            runs: Vec::new(),
        }
    }

    fn entry_len(&self) -> usize {
        4 + self.codebook.dims() as usize
    }

    /// Bytes copied per read when assembling the file: with the output buffer, at most a
    /// quarter of the build's memory, beside the half the in-memory lists may hold.
    fn piece_bytes(&self) -> usize {
        let entries = (self.segment.memory_bytes as usize / 8) / self.entry_len();
        entries.max(1) * self.entry_len()
    }

    fn spill(&mut self) -> Result<(), IndexBuildError> {
        let files = &self.index.files;
        let rel = format!(
            "{INDEXES_DIR}/d{}-s{:06}-ivf-run{:04}.tmp",
            self.index.definition_id,
            self.segment.segment_id,
            self.runs.len()
        );
        let mut file = files.fs.create(&files.root.join(&rel))?;
        let entry_len = self.entry_len();
        let mut counts = Vec::with_capacity(self.lists.len());
        for l in &mut self.lists {
            counts.push((l.len() / entry_len) as u32);
            file.append(l)?;
            *l = Vec::new();
        }
        self.held = 0;
        self.runs.push(Run { rel, file, counts });
        Ok(())
    }
}

impl SegmentIndexBuild for IvfBuild {
    fn add(&mut self, ordinal: u32, _doc_key: DocKey, put: &Put) -> Result<(), IndexBuildError> {
        let field = self.index.field_id;
        let mut of_field = put.vectors.iter().filter(|v| v.field_id == field);
        let (Some(v), None) = (of_field.next(), of_field.next()) else {
            // None, or the field twice (an invalid Projection row): nothing to index.
            return Ok(());
        };
        if v.values.len() != self.codebook.dims() as usize
            || !v.values.iter().all(|x| x.is_finite())
        {
            metrics::counter!(SKIPPED).increment(1);
            return Ok(());
        }
        let list = &mut self.lists[self.codebook.assign(&v.values) as usize];
        let before = list.capacity();
        list.extend_from_slice(&ordinal.to_le_bytes());
        self.codebook.quantize(&v.values, list);
        self.held += list.capacity() - before;
        if self.held as u64 >= self.segment.memory_bytes / 2 {
            self.spill()?;
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>, out: &mut IndexOutput<'_>) -> Result<(), IndexBuildError> {
        let cb = &self.codebook;
        let header = FileHeader {
            first_seq: self.segment.first_seq,
            ..self.index.shard_header
        };
        let mut writer = IvfListsWriter::new(
            header,
            self.index.field_id,
            cb.dims(),
            cb.version,
            self.segment.rowset_id,
            cb.nlist(),
        )
        .map_err(failed)?;
        let (_, mut file) = out.create(&lists_suffix(cb.version)[1..])?;
        file.append(&writer.header_bytes())?;
        let (entry_len, piece) = (self.entry_len(), self.piece_bytes());
        let mut offsets = vec![0u64; self.runs.len()];
        let (mut read, mut written) = (Vec::new(), Vec::new());
        for list in 0..cb.nlist() {
            for (run, offset) in self.runs.iter().zip(&mut offsets) {
                let mut left = run.counts[list as usize] as usize * entry_len;
                while left > 0 {
                    let n = left.min(piece);
                    read.resize(n, 0);
                    run.file.read_at(*offset, &mut read)?;
                    writer.push(list, &read, &mut written).map_err(failed)?;
                    file.append(&written)?;
                    written.clear();
                    (*offset, left) = (*offset + n as u64, left - n);
                }
            }
            for p in self.lists[list as usize].chunks(piece) {
                writer.push(list, p, &mut written).map_err(failed)?;
                file.append(&written)?;
                written.clear();
            }
            self.lists[list as usize] = Vec::new();
        }
        file.append(&writer.finish())?;
        file.finish()
    }
}

impl Drop for IvfBuild {
    fn drop(&mut self) {
        // Best effort: whatever stays behind is removed when the next Deriver starts.
        for run in &self.runs {
            match self
                .index
                .files
                .fs
                .remove(&self.index.files.root.join(&run.rel))
            {
                Ok(()) | Err(FsError::Crashed) => {}
                Err(error) => {
                    tracing::warn!(%error, rel = run.rel, "removing an IVF spill run failed")
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::EngineConfig;
    use crate::derived::{DerivedFiles, Staging};
    use crate::fs::{Fs, RealFs};
    use crate::log::ShardIdentity;
    use crate::manifest::ManifestStore;
    use std::sync::Mutex;
    use thoth_format::{InlineVector, IvfDirectory, PayloadEncoding};

    const IDENTITY: ShardIdentity = ShardIdentity {
        tenant_id: 1,
        collection_id: 2,
        shard_id: 3,
    };

    /// Builds lists over the same entries with `memory_bytes`, returns the file and what is
    /// left in `indexes/` once the build is gone, besides the staged file.
    fn build(root: &std::path::Path, memory_bytes: u64) -> (Vec<u8>, Vec<String>) {
        let fs: Arc<dyn Fs> = Arc::new(RealFs);
        fs.create_dir_all(&root.join(INDEXES_DIR)).unwrap();
        let shard_header = FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 3,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        };
        let header = FileHeader {
            origin_shard_id: 0,
            ..shard_header
        };
        let codebook = Arc::new(
            Codebook::new(
                header,
                9,
                1,
                2,
                vec![0.0, 0.0, 10.0, 0.0, 0.0, 10.0, 10.0, 10.0],
                vec![0.0, 0.0],
                vec![0.05, 0.05],
            )
            .unwrap(),
        );
        let d = Arc::new(Definition {
            definition_id: 5,
            field_id: 9,
            files: DerivedFiles {
                fs: Arc::clone(&fs),
                root: root.to_owned(),
                read_chunk: 4096,
            },
            shard_header,
            config: EngineConfig::default(),
            codebook: Mutex::new(Some(Arc::clone(&codebook))),
            rowsets: Mutex::default(),
            ann_bytes: metrics::gauge!("unused"),
        });
        let segment = SegmentBuild {
            segment_id: 4,
            rowset_id: 4,
            first_seq: 10,
            last_seq: 900,
            tier: 0,
            memory_bytes,
        };
        let mut b = Box::new(IvfBuild::new(Arc::clone(&d), codebook, &segment));
        for i in 0..300u32 {
            let x = (i * 7 % 13) as f32;
            let values = match i % 5 {
                4 => vec![x; 3], // other dimensions: skipped
                _ => vec![x, (i * 3 % 11) as f32],
            };
            let put = Put {
                pk: vec![],
                vectors: vec![InlineVector {
                    field_id: 9,
                    values,
                }],
                payload_encoding: PayloadEncoding::Cbor,
                payload: vec![0xa0],
            };
            let key = DocKey {
                origin_shard_id: 3,
                put_seq: 10 + u64::from(i),
            };
            b.add(i, key, &put).unwrap();
        }
        let store = Arc::new(ManifestStore::open(Arc::clone(&fs), root, IDENTITY).unwrap());
        let mut staging = Staging::new(Arc::clone(&fs), root.to_owned(), store);
        let mut out = IndexOutput {
            staging: &mut staging,
            prefix: "d5-s000004".into(),
            files: Vec::new(),
        };
        b.finish(&mut out).unwrap();
        let rel = out.files.pop().unwrap();
        let bytes = std::fs::read(root.join(format!("{rel}.tmp"))).unwrap();
        let left = fs
            .list(&root.join(INDEXES_DIR))
            .unwrap()
            .into_iter()
            .filter(|n| !rel.ends_with(n.trim_end_matches(".tmp")))
            .collect();
        (bytes, left)
    }

    #[test]
    fn a_build_that_spills_runs_writes_the_file_an_unspilled_one_writes() {
        let dir = tempfile::tempdir().unwrap();
        let (whole, _) = build(&dir.path().join("a"), 1 << 30);
        let (spilled, left) = build(&dir.path().join("b"), 64);
        assert_eq!(spilled, whole);
        assert!(left.is_empty(), "spill runs left behind: {left:?}");
        let d = IvfDirectory::decode_file(&whole).unwrap();
        assert_eq!(
            d.footer.entry_count, 240,
            "the 60 vectors of other dims are skipped"
        );
        let mut total = 0;
        for l in 0..d.footer.nlist {
            let (offset, len) = d.list_span(l);
            let list = d
                .decode_list(l, &whole[offset as usize..offset as usize + len])
                .unwrap();
            total += list.len();
        }
        assert_eq!(total, 240);
    }
}
