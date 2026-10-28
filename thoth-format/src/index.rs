//! Index files: one Index definition's files over one Segment, read in pages, never whole.
//!
//! Every kind is `FileHeader | payloads | pages | directory | IndexFooter`. The text index
//! (`PDSB`, BM25 postings) and the equality index (`PDSM`, Roaring bitmaps) are term indexes:
//! - payloads: one per term, in term order, contiguous from the header's end. A text term's is
//!   its postings ([`crate::postings`]), an equality term's its portable Roaring bitmap.
//! - pages: the paged `fst` lexicon. A page is `fst | (len u32 | count u32 | crc32c u32) per
//!   term`: the fst maps each term to its index in the page (0, 1, ...), and the entry gives its
//!   payload's length, its document count and its payload CRC (for postings, the skip table's).
//!   A payload's offset is the page's `first_payload` plus the lengths before it.
//! - directory: `page_count u32 | (key_len u16 | first_key | term_count u32 | page_len u32 |
//!   page_crc u32 | first_payload u64)*`, resident while the file is open. Pages follow each
//!   other from `pages_offset`.
//!
//! The numeric index (`PDSN`, [`crate::docvalues`]) has blocks for payloads and no pages.
//!
//! The footer is `field_id u16 | flags u16 | block_size u32 | rowset_id u64 | rowset_len u64 |
//! doc_count u64 | sum_len u64 | entry_count u64 | pages_offset u64 | dir_offset u64 | dir_len
//! u32 | dir_crc u32 | crc32c u32 | "PDIE"`, its CRC over bytes `0..72`. Flags bit 0 is
//! reserved for term positions and every flag is written 0 and refused otherwise.
//!
//! Every page, payload and block is under its own CRC, held by whatever points at it, so a
//! reader verifies exactly what it reads. Every structural check runs when a piece is decoded,
//! and the encoders run the decoders over what they write.
use crate::codec::{check_crc, check_magic, Reader};
use crate::docvalues::{decode_numeric_block, NumericDirectory};
use crate::limits::{MAX_INDEX_BLOCK_ENTRIES, MAX_ROWSET_DOC_KEYS, MAX_TERM_BYTES};
use crate::postings::verify_postings;
use crate::projection::{behind_crc, read_bitmap};
use crate::rowset::check_derived_header;
use crate::{FileHeader, FileKind, FormatError};
use roaring::RoaringBitmap;

fn bad<T>(m: &'static str) -> Result<T, FormatError> {
    Err(FormatError::Malformed(m))
}

/// The fixed tail of every index file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct IndexFooter {
    pub field_id: u16,
    /// Bit 0 reserved for term positions. Always 0 in this version.
    pub flags: u16,
    /// Postings per block (text) or entries per block (numeric); 0 for the equality index.
    pub block_size: u32,
    /// The Segment's Rowset: every ordinal is below `rowset_len`.
    pub rowset_id: u64,
    pub rowset_len: u64,
    /// Rowset entries with at least one indexed term or value in the field.
    pub doc_count: u64,
    /// Text: terms over every document (BM25 field length sum). 0 otherwise.
    pub sum_len: u64,
    /// Terms (term indexes) or `(value, ordinal)` entries (numeric).
    pub entry_count: u64,
    pub pages_offset: u64,
    pub dir_offset: u64,
    pub dir_len: u32,
    pub dir_crc: u32,
}

impl IndexFooter {
    pub const LEN: usize = 80;
    pub const MAGIC: [u8; 4] = *b"PDIE";

    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut out = Vec::with_capacity(Self::LEN);
        out.extend_from_slice(&self.field_id.to_le_bytes());
        out.extend_from_slice(&self.flags.to_le_bytes());
        out.extend_from_slice(&self.block_size.to_le_bytes());
        for v in [
            self.rowset_id,
            self.rowset_len,
            self.doc_count,
            self.sum_len,
            self.entry_count,
            self.pages_offset,
            self.dir_offset,
        ] {
            out.extend_from_slice(&v.to_le_bytes());
        }
        out.extend_from_slice(&self.dir_len.to_le_bytes());
        out.extend_from_slice(&self.dir_crc.to_le_bytes());
        out.extend_from_slice(&crc32c::crc32c(&out).to_le_bytes());
        out.extend_from_slice(&Self::MAGIC);
        out.try_into().unwrap()
    }

    /// Decodes the last [`Self::LEN`] bytes of a `file_len`-byte file of `kind`.
    pub fn decode(buf: &[u8], file_len: u64, kind: FileKind) -> Result<Self, FormatError> {
        let mut r = Reader::new(buf);
        let f = Self {
            field_id: r.u16()?,
            flags: r.u16()?,
            block_size: r.u32()?,
            rowset_id: r.u64()?,
            rowset_len: r.u64()?,
            doc_count: r.u64()?,
            sum_len: r.u64()?,
            entry_count: r.u64()?,
            pages_offset: r.u64()?,
            dir_offset: r.u64()?,
            dir_len: r.u32()?,
            dir_crc: r.u32()?,
        };
        let crc = r.u32()?;
        check_magic(r.array()?, Self::MAGIC)?;
        r.finish()?;
        check_crc(&buf[..Self::LEN - 8], crc)?;
        f.check(file_len, kind)?;
        Ok(f)
    }

    fn check(&self, file_len: u64, kind: FileKind) -> Result<(), FormatError> {
        if self.flags != 0 {
            return bad("reserved index flags set (term positions are not supported yet)");
        }
        if self.rowset_len > MAX_ROWSET_DOC_KEYS || self.doc_count > self.rowset_len {
            return bad("index footer counts beyond its Rowset");
        }
        let end = self
            .dir_offset
            .checked_add(self.dir_len.into())
            .and_then(|e| e.checked_add(Self::LEN as u64));
        if self.pages_offset < FileHeader::LEN as u64
            || self.dir_offset < self.pages_offset
            || end != Some(file_len)
        {
            return bad("index sections do not tile the file");
        }
        let blocks = (1..=MAX_INDEX_BLOCK_ENTRIES).contains(&self.block_size);
        let ok = match kind {
            FileKind::TextIndex => {
                blocks
                    && (self.doc_count == 0) == (self.sum_len == 0)
                    && self.sum_len >= self.doc_count
            }
            FileKind::EqualityIndex => self.block_size == 0 && self.sum_len == 0,
            FileKind::NumericIndex => {
                blocks && self.sum_len == 0 && self.pages_offset == self.dir_offset
            }
            _ => false,
        };
        if !ok {
            return bad("index footer fields disagree with its kind");
        }
        Ok(())
    }
}

/// One lexicon page as the directory lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageRef {
    pub first_key: Vec<u8>,
    pub term_count: u32,
    pub offset: u64,
    pub len: u32,
    pub crc: u32,
    /// Offset of the payload of the page's first term.
    pub first_payload: u64,
}

const PAGE_REF_MIN_LEN: usize = 2 + 1 + 4 + 4 + 4 + 8;

/// A term index's resident lexicon directory: which page holds a term.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Lexicon {
    pub pages: Vec<PageRef>,
    payload_end: u64,
}

impl Lexicon {
    /// Decodes the directory bytes `dir` of the file `footer` closes.
    pub fn decode(dir: &[u8], footer: &IndexFooter) -> Result<Self, FormatError> {
        if dir.len() != footer.dir_len as usize {
            return bad("lexicon directory length disagrees with the footer");
        }
        check_crc(dir, footer.dir_crc)?;
        Self::decode_checked(dir, footer).map_err(behind_crc)
    }

    fn decode_checked(dir: &[u8], footer: &IndexFooter) -> Result<Self, FormatError> {
        let mut r = Reader::new(dir);
        let n = r.u32()? as usize;
        // Bound by bytes present before allocating for an untrusted count.
        let mut pages: Vec<PageRef> = Vec::with_capacity(n.min(r.remaining() / PAGE_REF_MIN_LEN));
        let (mut offset, mut terms) = (footer.pages_offset, 0u64);
        for _ in 0..n {
            let key_len = r.u16()? as usize;
            let first_key = r.bytes(key_len)?.to_vec();
            let page = PageRef {
                first_key,
                term_count: r.u32()?,
                offset,
                len: r.u32()?,
                crc: r.u32()?,
                first_payload: r.u64()?,
            };
            if page.first_key.is_empty() || page.first_key.len() > MAX_TERM_BYTES {
                return bad("lexicon key empty or beyond MAX_TERM_BYTES");
            }
            if page.term_count == 0 {
                return bad("empty lexicon page");
            }
            let in_order = match pages.last() {
                None => page.first_payload == FileHeader::LEN as u64,
                Some(prev) => {
                    prev.first_key < page.first_key && prev.first_payload < page.first_payload
                }
            };
            if !in_order || page.first_payload >= footer.pages_offset {
                return bad("lexicon pages out of order");
            }
            offset = offset
                .checked_add(page.len.into())
                .ok_or(FormatError::Malformed("lexicon pages overflow"))?;
            terms += u64::from(page.term_count);
            pages.push(page);
        }
        r.finish()?;
        if offset != footer.dir_offset || terms != footer.entry_count {
            return bad("lexicon pages disagree with the footer");
        }
        if pages.is_empty() && footer.pages_offset != FileHeader::LEN as u64 {
            return bad("payloads without a lexicon");
        }
        Ok(Self {
            pages,
            payload_end: footer.pages_offset,
        })
    }

    /// The page that holds `key` if any page does.
    pub fn page_for(&self, key: &[u8]) -> Option<usize> {
        self.pages
            .partition_point(|p| p.first_key.as_slice() <= key)
            .checked_sub(1)
    }

    /// Decodes page `i` from its bytes.
    pub fn decode_page(
        &self,
        i: usize,
        bytes: &[u8],
        rowset_len: u64,
    ) -> Result<LexiconPage, FormatError> {
        let page = self
            .pages
            .get(i)
            .ok_or(FormatError::Malformed("no such lexicon page"))?;
        let next = self.pages.get(i + 1);
        LexiconPage::decode(
            bytes,
            page,
            next.map(|p| p.first_key.as_slice()),
            next.map_or(self.payload_end, |p| p.first_payload),
            rowset_len,
        )
    }

    pub fn heap_bytes(&self) -> usize {
        self.pages.capacity() * std::mem::size_of::<PageRef>()
            + self
                .pages
                .iter()
                .map(|p| p.first_key.capacity())
                .sum::<usize>()
    }
}

/// One term's payload as a lexicon page holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TermEntry {
    pub offset: u64,
    pub len: u32,
    /// Documents holding the term: postings or bitmap cardinality.
    pub count: u32,
    pub crc: u32,
}

const TERM_ENTRY_LEN: usize = 12;

/// One decoded lexicon page: its fst and its terms' entries.
pub struct LexiconPage {
    map: fst::Map<Vec<u8>>,
    entries: Vec<TermEntry>,
}

impl std::fmt::Debug for LexiconPage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LexiconPage")
            .field("terms", &self.entries.len())
            .finish()
    }
}

impl LexiconPage {
    /// `next_key` is the next page's first key and `payload_end` where this page's payloads
    /// must end: the next page's first payload, or the pages' offset for the last page.
    fn decode(
        bytes: &[u8],
        page: &PageRef,
        next_key: Option<&[u8]>,
        payload_end: u64,
        rowset_len: u64,
    ) -> Result<Self, FormatError> {
        if bytes.len() != page.len as usize {
            return bad("lexicon page length disagrees with the directory");
        }
        check_crc(bytes, page.crc)?;
        let entries_len = (page.term_count as usize)
            .checked_mul(TERM_ENTRY_LEN)
            .filter(|&n| n < bytes.len())
            .ok_or(FormatError::Malformed(
                "lexicon page shorter than its entries",
            ))?;
        let (fst_bytes, entry_bytes) = bytes.split_at(bytes.len() - entries_len);
        let keys = canonical_fst(fst_bytes, page.term_count as usize)?;
        let last = keys.last().expect("a page holds at least one term");
        if keys[0] != page.first_key || next_key.is_some_and(|n| last.as_slice() >= n) {
            return bad("lexicon page keys disagree with the directory");
        }
        let mut r = Reader::new(entry_bytes);
        let mut entries = Vec::with_capacity(keys.len());
        let mut offset = page.first_payload;
        for _ in 0..keys.len() {
            let e = TermEntry {
                offset,
                len: r.u32()?,
                count: r.u32()?,
                crc: r.u32()?,
            };
            if e.len == 0 || e.count == 0 || u64::from(e.count) > rowset_len {
                return bad("lexicon term entry out of range");
            }
            offset = offset
                .checked_add(e.len.into())
                .ok_or(FormatError::Malformed("lexicon payloads overflow"))?;
            entries.push(e);
        }
        if offset != payload_end {
            return bad("lexicon page payloads do not tile their range");
        }
        let map = fst::Map::new(fst_bytes.to_vec())
            .map_err(|_| FormatError::Malformed("lexicon page fst does not open"))?;
        Ok(Self { map, entries })
    }

    pub fn get(&self, key: &[u8]) -> Option<TermEntry> {
        self.map.get(key).map(|i| self.entries[i as usize])
    }

    pub fn entries(&self) -> &[TermEntry] {
        &self.entries
    }

    /// Every term of the page, in order.
    pub fn keys(&self) -> Vec<Vec<u8>> {
        use fst::Streamer;
        let mut out = Vec::with_capacity(self.entries.len());
        let mut s = self.map.stream();
        while let Some((k, _)) = s.next() {
            out.push(k.to_vec());
        }
        out
    }

    pub fn heap_bytes(&self) -> usize {
        self.map.as_fst().as_bytes().len()
            + self.entries.capacity() * std::mem::size_of::<TermEntry>()
    }
}

fn not_canonical() -> FormatError {
    FormatError::Malformed("lexicon page fst is not one the writer builds")
}

/// The keys of an untrusted fst mapping its `n` keys to 0, 1, ... in order, refused unless
/// rebuilding the fst from those keys gives back exactly its bytes. `fst` trusts its input and
/// may panic on forged bytes, so the walk is bounded and its panics are caught; once the bytes
/// are canonical, lookups are on an fst the builder wrote.
fn canonical_fst(bytes: &[u8], n: usize) -> Result<Vec<Vec<u8>>, FormatError> {
    let walked = std::panic::catch_unwind(|| walk_fst(bytes, n)).map_err(|_| not_canonical())?;
    let mut pairs = walked.ok_or_else(not_canonical)?;
    if pairs.len() != n {
        return Err(not_canonical());
    }
    pairs.sort_unstable();
    let mut b = fst::MapBuilder::memory();
    for (i, (k, v)) in pairs.iter().enumerate() {
        if *v != i as u64 {
            return Err(not_canonical());
        }
        b.insert(k, *v).map_err(|_| not_canonical())?;
    }
    if b.into_inner().map_err(|_| not_canonical())? != bytes {
        return Err(not_canonical());
    }
    Ok(pairs.into_iter().map(|(k, _)| k).collect())
}

/// Every `(key, value)` of an fst, depth first, or `None` once it holds more than `max_keys`
/// keys, a key longer than [`MAX_TERM_BYTES`], or more transitions than such keys need.
fn walk_fst(bytes: &[u8], max_keys: usize) -> Option<Vec<(Vec<u8>, u64)>> {
    let fst = fst::raw::Fst::new(bytes).ok()?;
    let mut budget = max_keys.checked_mul(MAX_TERM_BYTES + 1)?;
    let mut out = Vec::new();
    let root = fst.root();
    if root.is_final() {
        out.push((Vec::new(), root.final_output().value()));
    }
    let mut key = Vec::new();
    let mut stack = vec![(root, 0usize, 0u64)];
    while let Some((node, next, value)) = stack.last_mut() {
        if *next == node.len() {
            stack.pop();
            key.pop();
            continue;
        }
        let t = node.transition(*next);
        *next += 1;
        budget = budget.checked_sub(1)?;
        if key.len() == MAX_TERM_BYTES || t.addr >= bytes.len() {
            return None;
        }
        let v = value.checked_add(t.out.value())?;
        let child = fst.node(t.addr);
        key.push(t.inp);
        if child.is_final() {
            if out.len() == max_keys {
                return None;
            }
            out.push((key.clone(), v.checked_add(child.final_output().value())?));
        }
        stack.push((child, 0, v));
    }
    Some(out)
}

/// What the lexicon records of a term's payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PayloadInfo {
    pub len: u32,
    pub count: u32,
    pub crc: u32,
}

/// One term's whole payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TermPayload {
    pub bytes: Vec<u8>,
    pub count: u32,
    pub crc: u32,
}

impl TermPayload {
    pub fn info(&self) -> Result<PayloadInfo, FormatError> {
        Ok(PayloadInfo {
            len: u32::try_from(self.bytes.len())
                .map_err(|_| FormatError::Malformed("term payload beyond 4 GiB"))?,
            count: self.count,
            crc: self.crc,
        })
    }
}

/// Encodes a non-empty equality bitmap of ordinals below `rowset_len`.
pub fn encode_bitmap(bitmap: &RoaringBitmap, rowset_len: u64) -> Result<TermPayload, FormatError> {
    if bitmap.max().is_none_or(|m| u64::from(m) >= rowset_len) {
        return bad("equality bitmap empty or beyond its Rowset");
    }
    let mut bytes = Vec::with_capacity(bitmap.serialized_size());
    bitmap
        .serialize_into(&mut bytes)
        .expect("writing to a Vec cannot fail");
    let p = TermPayload {
        crc: crc32c::crc32c(&bytes),
        count: bitmap.len() as u32,
        bytes,
    };
    let info = p.info()?;
    let entry = TermEntry {
        offset: 0,
        len: info.len,
        count: info.count,
        crc: info.crc,
    };
    decode_bitmap(&p.bytes, &entry, rowset_len)?;
    Ok(p)
}

/// Decodes an equality term's bitmap: canonical bytes, its entry's cardinality, inside the Rowset.
pub fn decode_bitmap(
    bytes: &[u8],
    entry: &TermEntry,
    rowset_len: u64,
) -> Result<RoaringBitmap, FormatError> {
    if bytes.len() != entry.len as usize {
        return bad("equality bitmap length disagrees with its entry");
    }
    check_crc(bytes, entry.crc)?;
    let mut r = Reader::new(bytes);
    let b = read_bitmap(&mut r, bytes.len())?;
    if b.len() != u64::from(entry.count) || b.max().is_none_or(|m| u64::from(m) >= rowset_len) {
        return bad("equality bitmap disagrees with its entry or Rowset");
    }
    Ok(b)
}

struct OpenPage {
    fst: fst::MapBuilder<Vec<u8>>,
    entries: Vec<u8>,
    first_key: Vec<u8>,
    terms: u32,
    first_payload: u64,
}

/// Streams a term index: the header, then each term's payload as the caller writes it, in
/// strictly increasing key order, then the pages, then [`TermIndexWriter::finish`]'s
/// directory and footer. The writer holds only the open page and the directory; closed pages
/// go to the caller, who writes them after every payload. Each page, the directory and the
/// footer are decoded before they are handed out (F9).
pub struct TermIndexWriter {
    kind: FileKind,
    header: FileHeader,
    footer: IndexFooter,
    page_bytes: usize,
    /// Offset of the next payload.
    payload_end: u64,
    pages_len: u64,
    dir: Vec<u8>,
    page_count: u32,
    page: Option<OpenPage>,
    last_key: Option<Vec<u8>>,
}

impl TermIndexWriter {
    /// `footer` gives everything but the counts and offsets, which the writer fills in.
    pub fn new(
        kind: FileKind,
        header: FileHeader,
        footer: IndexFooter,
        page_bytes: u32,
    ) -> Result<Self, FormatError> {
        check_derived_header(&header)?;
        if !matches!(kind, FileKind::TextIndex | FileKind::EqualityIndex) {
            return bad("not a term index kind");
        }
        Ok(Self {
            kind,
            header,
            footer,
            page_bytes: page_bytes as usize,
            payload_end: FileHeader::LEN as u64,
            pages_len: 0,
            dir: Vec::new(),
            page_count: 0,
            page: None,
            last_key: None,
        })
    }

    pub fn header_bytes(&self) -> [u8; FileHeader::LEN] {
        self.header.encode(self.kind)
    }

    /// Records the next term, whose payload the caller writes after the previous one. A page
    /// that closes is appended to `pages`. A refused term leaves the writer as it was.
    pub fn add(
        &mut self,
        key: &[u8],
        info: &PayloadInfo,
        pages: &mut Vec<u8>,
    ) -> Result<(), FormatError> {
        if key.is_empty() || key.len() > MAX_TERM_BYTES {
            return bad("lexicon key empty or beyond MAX_TERM_BYTES");
        }
        if self.last_key.as_deref().is_some_and(|k| k >= key) {
            return bad("lexicon keys not strictly increasing");
        }
        if info.len == 0 || info.count == 0 || u64::from(info.count) > self.footer.rowset_len {
            return bad("term payload empty or beyond its Rowset");
        }
        let full = self
            .page
            .as_ref()
            .is_some_and(|p| p.fst.bytes_written() as usize + p.entries.len() >= self.page_bytes);
        if full {
            self.close_page(pages)?;
        }
        let first_payload = self.payload_end;
        let page = self.page.get_or_insert_with(|| OpenPage {
            fst: fst::MapBuilder::memory(),
            entries: Vec::new(),
            first_key: key.to_vec(),
            terms: 0,
            first_payload,
        });
        page.fst
            .insert(key, u64::from(page.terms))
            .expect("keys arrive in order");
        page.terms += 1;
        for v in [info.len, info.count, info.crc] {
            page.entries.extend_from_slice(&v.to_le_bytes());
        }
        self.payload_end += u64::from(info.len);
        self.last_key = Some(key.to_vec());
        self.footer.entry_count += 1;
        Ok(())
    }

    fn close_page(&mut self, pages: &mut Vec<u8>) -> Result<(), FormatError> {
        let Some(p) = self.page.take() else {
            return Ok(());
        };
        let mut bytes = p.fst.into_inner().expect("writing to a Vec cannot fail");
        bytes.extend_from_slice(&p.entries);
        let page = PageRef {
            first_key: p.first_key,
            term_count: p.terms,
            offset: 0,
            len: u32::try_from(bytes.len())
                .map_err(|_| FormatError::Malformed("lexicon page beyond 4 GiB"))?,
            crc: crc32c::crc32c(&bytes),
            first_payload: p.first_payload,
        };
        LexiconPage::decode(
            &bytes,
            &page,
            None,
            self.payload_end,
            self.footer.rowset_len,
        )?;
        self.dir
            .extend_from_slice(&(page.first_key.len() as u16).to_le_bytes());
        self.dir.extend_from_slice(&page.first_key);
        self.dir.extend_from_slice(&page.term_count.to_le_bytes());
        self.dir.extend_from_slice(&page.len.to_le_bytes());
        self.dir.extend_from_slice(&page.crc.to_le_bytes());
        self.dir
            .extend_from_slice(&page.first_payload.to_le_bytes());
        pages.extend_from_slice(&bytes);
        self.pages_len += bytes.len() as u64;
        self.page_count += 1;
        Ok(())
    }

    /// Bytes held: the open page and the directory.
    pub fn heap_bytes(&self) -> usize {
        self.dir.capacity()
            + self
                .page
                .as_ref()
                .map_or(0, |p| p.fst.bytes_written() as usize + p.entries.capacity())
    }

    /// Closes the last page into `pages`; returns the directory and footer, which end the file.
    pub fn finish(mut self, pages: &mut Vec<u8>) -> Result<Vec<u8>, FormatError> {
        self.close_page(pages)?;
        let mut dir = self.page_count.to_le_bytes().to_vec();
        dir.extend_from_slice(&self.dir);
        let f = &mut self.footer;
        f.pages_offset = self.payload_end;
        f.dir_offset = self.payload_end + self.pages_len;
        f.dir_len = u32::try_from(dir.len())
            .map_err(|_| FormatError::Malformed("lexicon directory beyond 4 GiB"))?;
        f.dir_crc = crc32c::crc32c(&dir);
        let footer = f.encode();
        let file_len = f.dir_offset + u64::from(f.dir_len) + IndexFooter::LEN as u64;
        let checked = IndexFooter::decode(&footer, file_len, self.kind)?;
        Lexicon::decode(&dir, &checked)?;
        dir.extend_from_slice(&footer);
        Ok(dir)
    }
}

/// A whole term index in one buffer: what tests and small indexes use.
pub fn encode_term_index(
    kind: FileKind,
    header: FileHeader,
    footer: IndexFooter,
    page_bytes: u32,
    terms: &[(&[u8], &TermPayload)],
) -> Result<Vec<u8>, FormatError> {
    let mut w = TermIndexWriter::new(kind, header, footer, page_bytes)?;
    let mut out = w.header_bytes().to_vec();
    let mut pages = Vec::new();
    for (key, payload) in terms {
        w.add(key, &payload.info()?, &mut pages)?;
        out.extend_from_slice(&payload.bytes);
    }
    let tail = w.finish(&mut pages)?;
    out.extend_from_slice(&pages);
    out.extend_from_slice(&tail);
    verify_index_file(&out, kind)?;
    Ok(out)
}

fn piece(bytes: &[u8], offset: u64, len: u64) -> Result<&[u8], FormatError> {
    let start = usize::try_from(offset).ok();
    let end = offset
        .checked_add(len)
        .and_then(|e| usize::try_from(e).ok());
    match (start, end) {
        (Some(s), Some(e)) if s <= e && e <= bytes.len() => Ok(&bytes[s..e]),
        _ => bad("index piece outside its file"),
    }
}

/// Decodes every piece of a whole index file of `kind`: what the encoders run over their
/// output, and what tests run over forged files. Readers decode the pieces they read instead.
pub fn verify_index_file(bytes: &[u8], kind: FileKind) -> Result<IndexFooter, FormatError> {
    let header = FileHeader::decode(bytes, kind)?;
    check_derived_header(&header)?;
    let len = bytes.len();
    if len < FileHeader::LEN + IndexFooter::LEN {
        return Err(FormatError::Truncated {
            needed: FileHeader::LEN + IndexFooter::LEN,
            available: len,
        });
    }
    let footer = IndexFooter::decode(&bytes[len - IndexFooter::LEN..], len as u64, kind)?;
    let dir = piece(bytes, footer.dir_offset, footer.dir_len.into())?;
    if kind == FileKind::NumericIndex {
        for b in &NumericDirectory::decode(dir, &footer)?.blocks {
            let block = piece(bytes, b.offset, b.byte_len())?;
            decode_numeric_block(block, b, footer.rowset_len)?;
        }
        return Ok(footer);
    }
    let lexicon = Lexicon::decode(dir, &footer)?;
    for (i, p) in lexicon.pages.iter().enumerate() {
        let page =
            lexicon.decode_page(i, piece(bytes, p.offset, p.len.into())?, footer.rowset_len)?;
        for e in page.entries() {
            let payload = piece(bytes, e.offset, e.len.into())?;
            match kind {
                FileKind::TextIndex => {
                    verify_postings(payload, e, footer.block_size, footer.rowset_len)?
                }
                _ => {
                    decode_bitmap(payload, e, footer.rowset_len)?;
                }
            }
        }
    }
    Ok(footer)
}
