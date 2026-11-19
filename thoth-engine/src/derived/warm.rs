//! Warms a merged Segment's files into the page cache before its publish (thoth-ng-g9mq).
//! Searches switch to the Segment at once, and a cold one of GBs then reads at the pace of a
//! device that ingest shares (G1, 23M: ~22 s of slow hybrid ticks after a tier-3 publish, text
//! first). The files are read, not only advised, so the warm-up knows when it is done and stops
//! at its deadline; it is a hint, so an error only ends it early.
//!
//! In what a search reads first: each text index's lexicon (footer, directory, pages), then the
//! postings tails (skip tables, read whole by every search of the term) of the terms whose tail
//! spans more than a page, most documents first; then every other file whole, smallest first
//! (Rowset, filter indexes, IVF lists: a vector search probes 1/16 of them); then the rest of
//! those terms' postings, most documents first, until the deadline. A term with a smaller tail
//! costs a cold search one small read, as warming it would.
//!
//! A big warm-up evicts its own first reads on a host short of memory (plexsrv 20M, 8 GiB
//! Engine: 8.7 GB in 15 s, the first searches after the tier-3 publish read the Rowset and
//! filter indexes cold, 289-310 ms; thoth-ng-o1qu.7), so the merge reads the part before the
//! postings again right before its publish (`rest` false), bounded by [`RETOUCH_LIMIT`]: what
//! is still cached reads at memory speed, and a second read keeps it the longer.
use crate::fs::{Fs, FsFile};
use std::path::Path;
use std::time::{Duration, Instant};
use thoth_format::{tail_read_len, FileKind, IndexFooter, Lexicon};

/// How long a merge warms its Segment at most before publishing it anyway.
pub(super) const WARM_LIMIT: Duration = Duration::from_secs(15);
/// How long the read again of the first reads takes at most. Cold, tier-3's ~1.5 GB of them
/// (with its IVF lists) take ~3 s at the ~580 MB/s plexsrv's warm-ups read; cached, well under
/// one.
pub(super) const RETOUCH_LIMIT: Duration = Duration::from_secs(5);
/// Bytes per read: the buffer a warm-up holds, besides one directory or lexicon page.
const CHUNK: u64 = 1 << 20;
/// Tails up to a page are not warmed.
const PAGE: u64 = 4096;

/// What a warm-up read, and whether it read all it meant to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Warmed {
    pub bytes: u64,
    pub done: bool,
}

/// Bytes `[offset, offset + len)` of file `file`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Span {
    file: usize,
    offset: u64,
    len: u64,
}

/// Reads the files `rels` under `root` as the module docs order them, until `until`; the long
/// terms' postings beyond their tails only if `rest`.
pub(super) fn warm(
    fs: &dyn Fs,
    root: &Path,
    rels: &[String],
    until: Instant,
    rest: bool,
) -> Warmed {
    let mut r = Reads {
        buf: Vec::new(),
        bytes: 0,
        until,
    };
    let files: Option<Vec<_>> = rels
        .iter()
        .map(|rel| fs.open(&root.join(rel)).ok())
        .collect();
    let done = files.is_some_and(|files| {
        r.plan(&files, rest).is_some_and(|plan| {
            plan.iter()
                .all(|s| r.touch(&*files[s.file], s.offset, s.len).is_some())
        })
    });
    Warmed {
        bytes: r.bytes,
        done,
    }
}

struct Reads {
    buf: Vec<u8>,
    bytes: u64,
    until: Instant,
}

impl Reads {
    /// Reads the text indexes' lexicons and returns the rest to read, in order, the long terms'
    /// postings beyond their tails only if `rest`. `None` past the deadline, or on an error.
    fn plan(&mut self, files: &[Box<dyn FsFile>], rest: bool) -> Option<Vec<Span>> {
        // (documents, the term's tail, the rest of its postings)
        let mut terms: Vec<(u32, Span, Span)> = Vec::new();
        let mut whole = Vec::new();
        for (i, file) in files.iter().enumerate() {
            let magic = self.fetch(&**file, 0, 4)?;
            if magic != FileKind::TextIndex.magic() {
                whole.push(Span {
                    file: i,
                    offset: 0,
                    len: file.len(),
                });
                continue;
            }
            let len = file.len();
            let at = len.checked_sub(IndexFooter::LEN as u64)?;
            let footer = self.fetch(&**file, at, IndexFooter::LEN as u64)?;
            let footer = IndexFooter::decode(footer, len, FileKind::TextIndex).ok()?;
            let dir = self.fetch(&**file, footer.dir_offset, footer.dir_len.into())?;
            let lexicon = Lexicon::decode(dir, &footer).ok()?;
            for (p, page) in lexicon.pages.iter().enumerate() {
                let bytes = self.fetch(&**file, page.offset, page.len.into())?;
                for e in lexicon.decode_page(p, bytes).ok()?.entries() {
                    let tail = tail_read_len(e, footer.block_size) as u64;
                    if tail > PAGE {
                        let rest = u64::from(e.len) - tail;
                        terms.push((
                            e.count,
                            Span {
                                file: i,
                                offset: e.offset + rest,
                                len: tail,
                            },
                            Span {
                                file: i,
                                offset: e.offset,
                                len: rest,
                            },
                        ));
                    }
                }
            }
        }
        terms.sort_by_key(|t| std::cmp::Reverse(t.0));
        whole.sort_by_key(|s| s.len);
        let tails = terms.iter().map(|t| t.1);
        let rest = terms.iter().filter(|_| rest).map(|t| t.2);
        Some(tails.chain(whole).chain(rest).collect())
    }

    /// Reads `len` bytes from `offset` a chunk at a time, advising the next chunk while it waits
    /// for one.
    fn touch(&mut self, file: &dyn FsFile, offset: u64, len: u64) -> Option<()> {
        let end = offset + len;
        let mut at = offset;
        while at < end {
            let n = (end - at).min(CHUNK);
            if end - at > n {
                file.will_need(at + n, (end - at - n).min(CHUNK));
            }
            self.fetch(file, at, n)?;
            at += n;
        }
        Some(())
    }

    /// The bytes `[offset, offset + len)`; `None` past the deadline, or on an error.
    fn fetch(&mut self, file: &dyn FsFile, offset: u64, len: u64) -> Option<&[u8]> {
        if Instant::now() >= self.until {
            return None;
        }
        self.buf.resize(usize::try_from(len).ok()?, 0);
        file.read_at(offset, &mut self.buf).ok()?;
        self.bytes += len;
        Some(&self.buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::RealFs;
    use thoth_format::{encode_postings, encode_term_index, FileHeader, Posting};

    /// A text index of a term in 400 documents (400 one-posting blocks: a 8 KiB tail) and one
    /// in 2 (a short tail), and a plain file: the tail, the plain file, then the long term's
    /// other postings; the short term only through its lexicon page.
    #[test]
    fn warms_tails_then_whole_files_then_postings_and_stops_at_the_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let posting = |ordinal| Posting {
            ordinal,
            tf: 1,
            len: 1,
        };
        let payload = |n: u32| {
            let p: Vec<Posting> = (0..n).map(posting).collect();
            encode_postings(&p, |_| 0, 1, 400).unwrap()
        };
        let (long, short) = (payload(400), payload(2));
        let footer = IndexFooter {
            field_id: 1,
            block_size: 1,
            rowset_id: 1,
            rowset_len: 400,
            doc_count: 400,
            sum_len: 402,
            ..Default::default()
        };
        let terms = [(&b"a"[..], &long), (&b"b"[..], &short)];
        let text = encode_term_index(
            FileKind::TextIndex,
            FileHeader {
                tenant_id: 1,
                collection_id: 2,
                origin_shard_id: 3,
                pack_id: 0,
                first_seq: 1,
                block_codec: 0,
            },
            footer,
            4096,
            &terms,
        )
        .unwrap();
        std::fs::write(dir.path().join("text"), &text).unwrap();
        std::fs::write(dir.path().join("other"), vec![7u8; 5000]).unwrap();
        let rels = ["text".to_owned(), "other".to_owned()];

        let files: Vec<_> = rels
            .iter()
            .map(|r| RealFs.open(&dir.path().join(r)).unwrap())
            .collect();
        let mut r = Reads {
            buf: Vec::new(),
            bytes: 0,
            until: Instant::now() + Duration::from_secs(60),
        };
        let plan = r.plan(&files, true).unwrap();
        let start = FileHeader::LEN as u64;
        let tail = tail_read_len(
            &thoth_format::TermEntry {
                offset: start,
                len: long.bytes.len() as u32,
                count: 400,
                crc: 0,
            },
            1,
        ) as u64;
        assert!(tail > PAGE);
        let rest = long.bytes.len() as u64 - tail;
        let span = |file, offset, len| Span { file, offset, len };
        assert_eq!(
            plan,
            [
                span(0, start + rest, tail),
                span(1, 0, 5000),
                span(0, start, rest)
            ]
        );
        let footer = IndexFooter::decode(
            &text[text.len() - IndexFooter::LEN..],
            text.len() as u64,
            FileKind::TextIndex,
        )
        .unwrap();
        // The magic of each file, then the page, directory and footer.
        let lexicon = 8 + text.len() as u64 - footer.pages_offset;
        assert_eq!(r.bytes, lexicon);
        // Without the rest: the tail and the plain file.
        assert_eq!(r.plan(&files, false).unwrap(), plan[..2]);

        let later = Instant::now() + Duration::from_secs(60);
        let warmed = warm(&RealFs, dir.path(), &rels, later, true);
        assert_eq!(
            warmed,
            Warmed {
                bytes: lexicon + long.bytes.len() as u64 + 5000,
                done: true
            }
        );
        let first = warm(&RealFs, dir.path(), &rels, later, false);
        assert_eq!(
            first,
            Warmed {
                bytes: lexicon + tail + 5000,
                done: true
            }
        );
        let warmed = warm(&RealFs, dir.path(), &rels, Instant::now(), true);
        assert_eq!(
            warmed,
            Warmed {
                bytes: 0,
                done: false
            }
        );
    }
}
