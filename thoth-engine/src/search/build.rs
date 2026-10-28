//! The text and filter definitions' [`SegmentIndexBuilder`]s: each collects its Segment's
//! entries in memory, within the build's `memory_bytes`, and writes its files at finish.
use super::{
    equality_key, field_values, filter_value, Analyzer, FilterValue, IndexDefinition, IndexKind,
};
use crate::config::TextIndexConfig;
use crate::derived::{
    IndexBuildError, IndexOutput, SegmentBuild, SegmentIndexBuild, SegmentIndexBuilder,
};
use ciborium::Value;
use roaring::RoaringBitmap;
use std::collections::BTreeMap;
use std::sync::Arc;
use thoth_format::{
    encode_bitmap, encode_numeric_index, encode_postings, DocKey, FileHeader, FileKind,
    FormatError, IndexFooter, Number, Posting, Put, TermIndexWriter,
};

/// File names under the definition's prefix.
pub(crate) const TEXT_FILE: &str = "bm25";
pub(crate) const EQUALITY_FILE: &str = "eq";
pub(crate) const NUMERIC_FILE: &str = "num";

/// Heap a new term costs beyond its bytes: its map node and postings vector.
const TERM_OVERHEAD: u64 = 96;

pub(super) fn builder(
    id: u64,
    def: &IndexDefinition,
    analyzer: Option<Arc<Analyzer>>,
    header: FileHeader,
    config: &TextIndexConfig,
) -> Arc<dyn SegmentIndexBuilder> {
    let common = Common {
        id,
        field_id: def.field_id,
        header,
        config: config.clone(),
    };
    match (&def.kind, analyzer) {
        (IndexKind::Text(_), Some(analyzer)) => Arc::new(TextBuilder { common, analyzer }),
        _ => Arc::new(FilterBuilder(common)),
    }
}

#[derive(Clone)]
struct Common {
    id: u64,
    field_id: u16,
    header: FileHeader,
    config: TextIndexConfig,
}

fn failed(e: FormatError) -> IndexBuildError {
    IndexBuildError::Failed(format!("encoding an index file: {e}"))
}

/// Tracks a build's heap against its `memory_bytes`.
struct Budget {
    bytes: u64,
    limit: u64,
}

impl Budget {
    fn charge(&mut self, bytes: u64) -> Result<(), IndexBuildError> {
        self.bytes += bytes;
        if self.bytes > self.limit {
            // shortcut: no spill to sorted runs yet, so a Segment whose entries outgrow the
            // build's memory fails its step (thoth-ng-ds2.35).
            return Err(IndexBuildError::Failed(format!(
                "index build needs more than its {} bytes",
                self.limit
            )));
        }
        Ok(())
    }
}

struct Segment {
    common: Common,
    segment: SegmentBuild,
    budget: Budget,
    /// Rowset entries seen: every ordinal is below it.
    rowset_len: u64,
}

impl Segment {
    fn new(common: &Common, segment: &SegmentBuild) -> Self {
        Self {
            common: common.clone(),
            segment: segment.clone(),
            budget: Budget {
                bytes: 0,
                limit: segment.memory_bytes,
            },
            rowset_len: 0,
        }
    }

    fn header(&self) -> FileHeader {
        FileHeader {
            first_seq: self.segment.first_seq,
            ..self.common.header
        }
    }

    fn footer(&self, block_size: u32, doc_count: u64, sum_len: u64) -> IndexFooter {
        IndexFooter {
            field_id: self.common.field_id,
            block_size,
            rowset_id: self.segment.rowset_id,
            rowset_len: self.rowset_len,
            doc_count,
            sum_len,
            ..Default::default()
        }
    }

    fn see(&mut self, ordinal: u32) -> Result<(), IndexBuildError> {
        if u64::from(ordinal) != self.rowset_len {
            return Err(IndexBuildError::Failed(format!(
                "ordinal {ordinal} out of order"
            )));
        }
        self.rowset_len += 1;
        Ok(())
    }
}

struct TextBuilder {
    common: Common,
    analyzer: Arc<Analyzer>,
}

impl SegmentIndexBuilder for TextBuilder {
    fn definition_id(&self) -> u64 {
        self.common.id
    }

    fn begin(&self, segment: &SegmentBuild) -> Result<Box<dyn SegmentIndexBuild>, IndexBuildError> {
        Ok(Box::new(TextBuild {
            seg: Segment::new(&self.common, segment),
            analyzer: Arc::clone(&self.analyzer),
            postings: BTreeMap::new(),
            doc_count: 0,
            sum_len: 0,
        }))
    }
}

struct TextBuild {
    seg: Segment,
    analyzer: Arc<Analyzer>,
    postings: BTreeMap<String, Vec<Posting>>,
    doc_count: u64,
    sum_len: u64,
}

impl SegmentIndexBuild for TextBuild {
    fn add(&mut self, ordinal: u32, _doc_key: DocKey, put: &Put) -> Result<(), IndexBuildError> {
        self.seg.see(ordinal)?;
        let values = field_values(put, self.seg.common.field_id);
        let texts = values.iter().filter_map(|v| match v {
            Value::Text(t) => Some(t.as_str()),
            _ => None,
        });
        let (tf, len) = self.analyzer.term_frequencies(texts);
        if len == 0 {
            return Ok(());
        }
        self.doc_count += 1;
        self.sum_len += u64::from(len);
        for (term, tf) in tf {
            let charge = if self.postings.contains_key(&term) {
                0
            } else {
                term.len() as u64 + TERM_OVERHEAD
            };
            let list = self.postings.entry(term).or_default();
            let cap = list.capacity();
            list.push(Posting { ordinal, tf, len });
            let grown = (list.capacity() - cap) * std::mem::size_of::<Posting>();
            self.seg.budget.charge(charge + grown as u64)?;
        }
        Ok(())
    }

    fn finish(self: Box<Self>, out: &mut IndexOutput<'_>) -> Result<(), IndexBuildError> {
        let block = self.seg.common.config.postings_block_docs;
        let mut w = TermIndexWriter::new(
            FileKind::TextIndex,
            self.seg.header(),
            self.seg.footer(block, self.doc_count, self.sum_len),
            self.seg.common.config.lexicon_page_bytes,
        )
        .map_err(failed)?;
        for (term, postings) in &self.postings {
            let payload = encode_postings(postings, block, self.seg.rowset_len).map_err(failed)?;
            w.add(term.as_bytes(), &payload).map_err(failed)?;
        }
        out.write(TEXT_FILE, &w.finish().map_err(failed)?)?;
        Ok(())
    }
}

struct FilterBuilder(Common);

impl SegmentIndexBuilder for FilterBuilder {
    fn definition_id(&self) -> u64 {
        self.0.id
    }

    fn begin(&self, segment: &SegmentBuild) -> Result<Box<dyn SegmentIndexBuild>, IndexBuildError> {
        Ok(Box::new(FilterBuild {
            seg: Segment::new(&self.0, segment),
            equality: BTreeMap::new(),
            numbers: Vec::new(),
            equality_docs: 0,
            numeric_docs: 0,
        }))
    }
}

struct FilterBuild {
    seg: Segment,
    equality: BTreeMap<Vec<u8>, RoaringBitmap>,
    numbers: Vec<(Number, u32)>,
    equality_docs: u64,
    numeric_docs: u64,
}

impl SegmentIndexBuild for FilterBuild {
    fn add(&mut self, ordinal: u32, _doc_key: DocKey, put: &Put) -> Result<(), IndexBuildError> {
        self.seg.see(ordinal)?;
        let (mut eq, mut num) = (false, false);
        for v in field_values(put, self.seg.common.field_id) {
            let Some(v) = filter_value(&v) else { continue };
            let n = match v {
                FilterValue::Int(i) => Number::Int(i),
                FilterValue::Float(f) => Number::Float(f),
                ref other => {
                    let key = equality_key(other).expect("text and bools have keys");
                    let charge = if self.equality.contains_key(&key) {
                        4
                    } else {
                        key.len() as u64 + TERM_OVERHEAD
                    };
                    self.equality.entry(key).or_default().insert(ordinal);
                    self.seg.budget.charge(charge)?;
                    eq = true;
                    continue;
                }
            };
            self.numbers.push((n, ordinal));
            self.seg
                .budget
                .charge(std::mem::size_of::<(Number, u32)>() as u64)?;
            num = true;
        }
        self.equality_docs += eq as u64;
        self.numeric_docs += num as u64;
        Ok(())
    }

    fn finish(self: Box<Self>, out: &mut IndexOutput<'_>) -> Result<(), IndexBuildError> {
        let seg = &self.seg;
        let mut w = TermIndexWriter::new(
            FileKind::EqualityIndex,
            seg.header(),
            seg.footer(0, self.equality_docs, 0),
            seg.common.config.lexicon_page_bytes,
        )
        .map_err(failed)?;
        for (key, bitmap) in &self.equality {
            let mut b = bitmap.clone();
            b.optimize();
            w.add(key, &encode_bitmap(&b, seg.rowset_len).map_err(failed)?)
                .map_err(failed)?;
        }
        out.write(EQUALITY_FILE, &w.finish().map_err(failed)?)?;
        let numeric = encode_numeric_index(
            seg.header(),
            seg.footer(
                seg.common.config.numeric_block_entries,
                self.numeric_docs,
                0,
            ),
            self.numbers,
        )
        .map_err(failed)?;
        out.write(NUMERIC_FILE, &numeric)?;
        Ok(())
    }
}
