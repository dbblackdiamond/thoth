//! IVF through the seam: today's flat index ([`FlatIvf::today`]) and ADR-0011's baseline C
//! ([`FlatIvf::c`]). Coarse centroids and PQ codes are trained by the engine's k-means into
//! the engine's [`Codebook`] (ADR-0012), assigned through its centroid groups (ADR-0010),
//! `nprobe` nearest lists probed, `k × rerank` candidates. Lists are resident; their file size
//! is counted as written once. Inserts after the build are assigned and encoded against the
//! same Codebook, as Segments built after training are. Deletes are ignored: dead entries are
//! filtered by `is_live` only and stay in the lists, as the engine's top-tier Segments keep them.
//!
//! C adds, each optional on the flat index:
//! - a [`Schedule`]: the list count follows the Shard's size, retrained when it quadruples, up
//!   to a cap. A retrain trains new coarse centroids and keeps the PQ codebook, so codes stay;
//!   entries are re-listed from their raw vectors (the Packs) or, with `relist_from_codes`,
//!   from their decoded codes. The old lists serve until the new ones are swapped in (8jg).
//! - `searchers`: a query's probed lists scored on that many threads, merged into one top-k.
//! - `resident_budget`: lists past the budget keep only their Ids in RAM; their codes are read
//!   from a file per probe (the over-budget path).
use super::packs::{no_cache, open_cold, read_cold};
use super::{par, process_cpu_ns, thread_cpu_ns, AnnIndex, Counters, Filter, Id, TopK, Vectors};
use std::borrow::Cow;
use std::fs::File;
use std::os::unix::fs::FileExt;
use thoth_engine::vector::kmeans::{self, Rng, Rows};
use thoth_format::{Codebook, FileHeader, Pq};

/// 0n2's rule C: `lists` at `per` entries, doubled each time the Shard quadruples, a quarter of
/// it below `per`, never above `cap`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Schedule {
    pub per: u64,
    pub lists: usize,
    pub cap: usize,
}

impl Schedule {
    /// 256 lists below 1M, 1,024 at 1M, 2,048 at 4M, then `cap`'s limit (default 2,048).
    pub fn c(cap: usize) -> Self {
        Self {
            per: 1_000_000,
            lists: 1024,
            cap,
        }
    }

    pub fn lists(&self, n: u64) -> usize {
        let lists = if n < self.per {
            self.lists / 4
        } else {
            // floor(log4(n / per)) doublings.
            let quads = (n / self.per).ilog2() / 2;
            self.lists << quads.min(32)
        };
        lists.clamp(1, self.cap)
    }
}

struct List {
    ids: Vec<Id>,
    /// Codes of `ids[spilled..]`, `m` bytes each; the first `spilled` are in the file at `at`.
    codes: Vec<u8>,
    spilled: usize,
    at: u64,
}

impl List {
    fn new() -> Self {
        Self {
            ids: Vec::new(),
            codes: Vec::new(),
            spilled: 0,
            at: 0,
        }
    }
}

pub struct FlatIvf {
    pub nlist: usize,
    pub nprobe: usize,
    pub rerank: usize,
    /// A filtered probe widens up to this many times `nprobe` (`vector_candidate_expansion`).
    pub expansion: usize,
    /// PQ subquantizers: code nibbles.
    pub m: usize,
    /// Training rows per list (the engine's `training_sample_vectors` / nlist).
    pub rows_per_list: usize,
    pub iterations: u32,
    /// The list count follows the size (C); `None` keeps `nlist`.
    pub schedule: Option<Schedule>,
    /// A retrain assigns decoded codes instead of raw vectors.
    pub relist_from_codes: bool,
    /// Threads a query's probed lists are scored on.
    pub searchers: usize,
    /// Code and Id bytes kept in RAM; lists past it are read from a file when probed.
    pub resident_budget: Option<u64>,
    cb: Option<Codebook>,
    lists: Vec<List>,
    spill: Option<File>,
    entries: u64,
    threads: usize,
}

fn header() -> FileHeader {
    FileHeader {
        tenant_id: 1,
        collection_id: 2,
        origin_shard_id: 0,
        pack_id: 0,
        first_seq: 0,
        block_codec: 0,
    }
}

impl FlatIvf {
    /// ADR-0012's configuration: 256 lists, nprobe 24, rerank 12, 32 rows per list, with the
    /// engine's 4-bit PQ (160 subspaces since thoth-ng-o1qu.4; 64 8-bit ones before).
    pub fn today() -> Self {
        Self {
            nlist: 256,
            nprobe: 24,
            rerank: 12,
            expansion: 4,
            m: thoth_engine::vector::PQ_SUBQUANTIZERS,
            rows_per_list: 32,
            iterations: 10,
            schedule: None,
            relist_from_codes: false,
            searchers: 1,
            resident_budget: None,
            cb: None,
            lists: Vec::new(),
            spill: None,
            entries: 0,
            threads: 1,
        }
    }

    /// ADR-0011's C: lists by [`Schedule::c`] up to `cap`, nprobe 64, 6 searching threads.
    pub fn c(cap: usize) -> Self {
        Self {
            schedule: Some(Schedule::c(cap)),
            nprobe: 64,
            searchers: 6,
            ..Self::today()
        }
    }

    fn entry_bytes(&self) -> u64 {
        thoth_format::code_len(self.m) as u64 + 4
    }

    fn codebook_bytes(&self) -> u64 {
        self.cb.as_ref().map_or(0, |c| c.heap_bytes() as u64)
    }

    /// Coarse centroids over the sample `ivf_recall` drew (ADR-0012's measurement), over `ids`
    /// in place of `0..n`, and the sample.
    fn train(&self, v: &dyn Vectors, ids: &[Id], nlist: usize) -> (Vec<f32>, Rows) {
        let mut sample = Rows::new(v.dims());
        for j in 0..(self.rows_per_list * nlist).min(ids.len()) {
            let at = crate::dataset::splitmix(j as u64 ^ 0x5A) % ids.len() as u64;
            sample.push(&v.get(ids[at as usize]));
        }
        let centroids = kmeans::kmeans(
            &sample,
            nlist,
            self.iterations,
            &mut Rng::new(nlist as u64),
            self.threads,
        );
        (centroids, sample)
    }

    /// Lists `ids` with their `codes` (`m` bytes each, row by row) under `cb`.
    fn fill(&mut self, cb: Codebook, ids: &[Id], assigned: &[u32], codes: &[u8]) {
        self.lists = (0..cb.nlist()).map(|_| List::new()).collect();
        for ((&id, &l), code) in ids
            .iter()
            .zip(assigned)
            .zip(codes.chunks_exact(thoth_format::code_len(self.m)))
        {
            let list = &mut self.lists[l as usize];
            list.ids.push(id);
            list.codes.extend_from_slice(code);
        }
        self.nlist = cb.nlist() as usize;
        self.entries = ids.len() as u64;
        self.cb = Some(cb);
        self.spill_past_budget();
    }

    /// Moves the codes of the lists past `resident_budget` (in list order) to a file.
    fn spill_past_budget(&mut self) {
        let Some(budget) = self.resident_budget else {
            return;
        };
        let path =
            std::env::temp_dir().join(format!("thoth-ann-spill-{}-{:p}", std::process::id(), self));
        let w = File::options()
            .write(true)
            .create_new(true)
            .open(&path)
            .expect("spill file");
        // Probes read through a cold handle; on macOS the writes keep no pages either.
        no_cache(&w);
        let f = open_cold(&path).expect("open spill file cold");
        std::fs::remove_file(&path).expect("unlink spill file");
        let (mut kept, mut at, per) = (self.codebook_bytes(), 0u64, self.entry_bytes());
        for l in &mut self.lists {
            let bytes = l.ids.len() as u64 * per;
            if kept + bytes <= budget {
                kept += bytes;
                continue;
            }
            w.write_all_at(&l.codes, at).expect("spill write");
            (l.spilled, l.at) = (l.ids.len(), at);
            at += l.codes.len() as u64;
            l.codes = Vec::new();
        }
        // On the device before O_DIRECT reads it.
        w.sync_data().expect("spill sync");
        self.spill = Some(f);
    }

    /// List `l`'s codes, the spilled ones read from the file.
    fn codes<'a>(&'a self, l: &'a List, c: &mut Counters) -> Cow<'a, [u8]> {
        if l.spilled == 0 {
            return Cow::Borrowed(&l.codes);
        }
        let mut buf = vec![0u8; l.spilled * thoth_format::code_len(self.m)];
        let f = self.spill.as_ref().expect("spilled");
        c.ssd_bytes += read_cold(f, l.at, &mut buf).expect("spill read");
        c.ssd_reads += 1;
        buf.extend_from_slice(&l.codes);
        Cow::Owned(buf)
    }

    /// The schedule's retrain to `nlist` lists: new coarse centroids, the PQ codebook kept, every
    /// entry re-listed from its raw vector or its decoded code. Built beside the old lists, which
    /// serve until the swap.
    fn retrain(&mut self, v: &dyn Vectors, nlist: usize, c: &mut Counters) {
        let (cpu, own) = (process_cpu_ns(), thread_cpu_ns());
        let old = self.cb.as_ref().expect("built");
        let pq = old.pq().expect("PQ codes").clone();
        let mut ids = Vec::with_capacity(self.entries as usize);
        let mut codes = Vec::with_capacity(self.entries as usize * thoth_format::code_len(self.m));
        for l in &self.lists {
            ids.extend_from_slice(&l.ids);
            codes.extend_from_slice(&self.codes(l, c));
        }
        let (centroids, _) = self.train(v, &ids, nlist);
        let cb = Codebook::new_pq(
            header(),
            1,
            old.version() + 1,
            v.dims() as u32,
            centroids,
            pq,
        )
        .unwrap();
        let n = ids.len();
        let code = |i: usize| {
            &codes[i * thoth_format::code_len(self.m)..][..thoth_format::code_len(self.m)]
        };
        let raw = |i: usize| cb.assign(&v.get(ids[i]));
        let (assigned, mut unmeasured) = if self.relist_from_codes {
            let pq = cb.pq().unwrap();
            let assigned = par(n, |i| cb.assign(&pq.decode(code(i))));
            // Measurement only, not C's cost: how many lists differ from raw assignment.
            let t = process_cpu_ns();
            let moved = (par(n, raw).iter().zip(&assigned))
                .filter(|(a, b)| a != b)
                .count();
            eprintln!(
                "retrain {} -> {nlist} lists over {n} from codes: {:.3}% of entries in another \
                 list than raw assignment picks",
                self.nlist,
                100.0 * moved as f64 / n as f64
            );
            c.bytes_read += n as u64 * self.entry_bytes();
            (assigned, process_cpu_ns() - t)
        } else {
            // From the Packs: assign and re-encode each raw vector (f16 frames, ADR-0013).
            let coded = par(n, |i| {
                let mut out = Vec::with_capacity(thoth_format::code_len(self.m));
                cb.quantize(&v.get(ids[i]), &mut out);
                (raw(i), out)
            });
            c.bytes_read += (n * v.dims() * 2) as u64;
            codes = coded.iter().flat_map(|x| x.1.iter().copied()).collect();
            eprintln!(
                "retrain {} -> {nlist} lists over {n} from raw vectors",
                self.nlist
            );
            (coded.into_iter().map(|x| x.0).collect(), 0)
        };
        c.distances += (n * nlist) as u64;
        self.fill(cb, &ids, &assigned, &codes);
        c.bytes_written += self.disk_bytes();
        // The other threads' CPU: the harness adds this thread's.
        unmeasured += thread_cpu_ns() - own;
        c.cpu_ns += (process_cpu_ns() - cpu).saturating_sub(unmeasured);
    }

    /// Scores `lists` into `heap`.
    fn scan(
        &self,
        lists: impl Iterator<Item = u32>,
        p: &thoth_format::PreparedQuery,
        filter: Option<Filter<'_>>,
        is_live: Filter<'_>,
        heap: &mut TopK,
        c: &mut Counters,
    ) {
        let cb = self.cb.as_ref().expect("built");
        for l in lists {
            let list = &self.lists[l as usize];
            let codes = self.codes(list, c);
            for (&id, code) in list
                .ids
                .iter()
                .zip(codes.chunks_exact(thoth_format::code_len(self.m)))
            {
                if filter.is_some_and(|f| !f(id)) {
                    continue;
                }
                let d = cb.prepared_distance(p, code);
                c.codes_scored += 1;
                if heap.admits(d) && is_live(id) {
                    heap.push(d, id);
                }
            }
        }
    }
}

impl AnnIndex for FlatIvf {
    fn build(&mut self, v: &dyn Vectors, ids: &[Id], threads: usize, c: &mut Counters) {
        self.threads = threads;
        let nlist = self
            .schedule
            .map_or(self.nlist, |s| s.lists(ids.len() as u64));
        let (centroids, sample) = self.train(v, ids, nlist);
        let codes = kmeans::pq(
            &sample,
            self.m,
            self.iterations,
            &mut Rng::new(self.m as u64),
            threads,
        );
        let pq = Pq::new(v.dims(), self.m, codes).expect("1 <= m <= dims");
        let cb = Codebook::new_pq(header(), 1, 1, v.dims() as u32, centroids, pq).unwrap();
        let coded = par(ids.len(), |i| {
            let x = v.get(ids[i]);
            let mut code = Vec::with_capacity(self.m);
            cb.quantize(&x, &mut code);
            (cb.assign(&x), code)
        });
        let assigned: Vec<u32> = coded.iter().map(|x| x.0).collect();
        let codes: Vec<u8> = coded.into_iter().flat_map(|x| x.1).collect();
        self.fill(cb, ids, &assigned, &codes);
        c.distances += (ids.len() * nlist) as u64;
        c.bytes_written += self.disk_bytes();
    }

    fn insert(&mut self, v: &dyn Vectors, id: Id, c: &mut Counters) {
        let cb = self.cb.as_ref().expect("built");
        let x = v.get(id);
        let l = cb.assign(&x) as usize;
        let list = &mut self.lists[l];
        list.ids.push(id);
        cb.quantize(&x, &mut list.codes);
        self.entries += 1;
        c.distances += self.nlist as u64;
        c.bytes_written += self.entry_bytes();
        if let Some(want) = self.schedule.map(|s| s.lists(self.entries)) {
            if want > self.nlist {
                self.retrain(v, want, c);
            }
        }
    }

    fn delete(&mut self, _: Id, _: &mut Counters) {}

    fn set_breadth(&mut self, nprobe: usize) {
        self.nprobe = nprobe;
    }

    fn search(
        &self,
        q: &[f32],
        k: usize,
        filter: Option<Filter<'_>>,
        is_live: Filter<'_>,
        c: &mut Counters,
    ) -> Vec<Id> {
        let cb = self.cb.as_ref().expect("built");
        let p = cb.prepare(q);
        let mut heap = TopK::new(k * self.rerank);
        let mut nprobe = self.nprobe.min(self.nlist);
        let mut probed = 0;
        loop {
            // nearest_lists is a prefix of a wider probe: only the new lists are scanned.
            let lists = cb.nearest_lists(q, nprobe);
            c.distances += self.nlist as u64;
            let new = &lists[probed..];
            let s = self.searchers.clamp(1, new.len().max(1));
            // Searcher t takes every s-th list, nearest first, into its own top-k.
            let part = |t: usize| new.iter().skip(t).step_by(s).copied();
            let reads = c.ssd_reads;
            let mut trips = 0;
            std::thread::scope(|sc| {
                let others: Vec<_> = (1..s)
                    .map(|t| {
                        let p = &p;
                        sc.spawn(move || {
                            let cpu = thread_cpu_ns();
                            let (mut h, mut c) = (TopK::new(k * self.rerank), Counters::default());
                            self.scan(part(t), p, filter, is_live, &mut h, &mut c);
                            c.cpu_ns = thread_cpu_ns() - cpu;
                            (h, c)
                        })
                    })
                    .collect();
                self.scan(part(0), &p, filter, is_live, &mut heap, c);
                trips = c.ssd_reads - reads;
                for h in others {
                    let (h, o) = h.join().unwrap();
                    heap.merge(h);
                    // Each searcher reads its spilled lists one after another.
                    trips = trips.max(o.ssd_reads);
                    c.add(&o);
                }
            });
            c.round_trips += trips;
            probed = lists.len();
            // The engine widens a filtered probe, doubling nprobe, while fewer than k came back.
            // shortcut: the engine's exact path for filters of <= 4,096 matches is not modelled.
            let most = (self.nprobe * self.expansion).min(self.nlist);
            if filter.is_none() || heap.len() >= k || probed >= most {
                return heap.into_sorted();
            }
            nprobe = (nprobe * 2).min(most);
        }
    }

    fn resident_bytes(&self) -> u64 {
        let codes: usize = self.lists.iter().map(|l| l.codes.len()).sum();
        self.entries * 4 + codes as u64 + self.codebook_bytes()
    }

    fn disk_bytes(&self) -> u64 {
        self.entries * self.entry_bytes() + self.codebook_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ann::workload::{Soak, Source};
    use crate::ann::Memory;

    #[test]
    fn the_schedule_doubles_lists_each_quadrupling_up_to_the_cap() {
        let c = Schedule::c(2048);
        let at = |n: u64| c.lists(n);
        assert_eq!(
            [
                at(1),
                at(999_999),
                at(1_000_000),
                at(3_999_999),
                at(4_000_000)
            ],
            [256, 256, 1024, 1024, 2048]
        );
        assert_eq!([at(16_000_000), at(100_000_000), at(u64::MAX)], [2048; 3]);
        assert_eq!(Schedule::c(4096).lists(16_000_000), 4096);
        for n in (0..40).map(|e| 1u64 << e) {
            assert!(at(n) <= 2048 && at(n) <= at(n * 2));
        }
    }

    fn memory(n: usize) -> (Memory, Soak) {
        let src = Soak::new(32, 8);
        let rows = (0..n as u64).flat_map(|r| src.vector(r)).collect();
        (Memory { dims: 32, rows }, src)
    }

    #[test]
    fn parallel_and_spilled_probes_give_the_serial_resident_top_k() {
        let (m, src) = memory(4_000);
        let ids: Vec<Id> = (0..4_000).collect();
        let small = || {
            let mut x = FlatIvf::today();
            // 16 4-bit subspaces: 8 code bytes.
            (x.nlist, x.m, x.nprobe) = (16, 16, 6);
            x
        };
        let mut serial = small();
        let mut parallel = FlatIvf {
            searchers: 4,
            resident_budget: Some(30_000),
            ..small()
        };
        let mut c = Counters::default();
        serial.build(&m, &ids, 4, &mut c);
        parallel.build(&m, &ids, 4, &mut c);
        assert!(parallel.resident_bytes() < parallel.disk_bytes());
        let live = |i: Id| !i.is_multiple_of(7);
        let mut reads = 0;
        for qi in 0..50 {
            let q = src.query(qi);
            let (mut a, mut b) = (Counters::default(), Counters::default());
            let want = serial.search(&q, 10, None, &live, &mut a);
            assert_eq!(parallel.search(&q, 10, None, &live, &mut b), want);
            assert_eq!(a.codes_scored, b.codes_scored);
            assert!(b.round_trips <= b.ssd_reads.div_ceil(4) + 1);
            reads += b.ssd_reads;
        }
        assert!(reads > 0, "some probed lists are spilled");
    }

    #[test]
    fn inserts_retrain_at_each_quadrupling_and_stop_at_the_cap() {
        let (m, src) = memory(20_000);
        for relist_from_codes in [false, true] {
            let mut idx = FlatIvf {
                schedule: Some(Schedule {
                    per: 1_000,
                    lists: 8,
                    cap: 16,
                }),
                relist_from_codes,
                m: 8,
                nprobe: 4,
                ..FlatIvf::today()
            };
            let mut c = Counters::default();
            idx.build(&m, &(0..500).collect::<Vec<_>>(), 4, &mut c);
            let mut seen = vec![idx.nlist];
            for id in 500..20_000 {
                idx.insert(&m, id, &mut c);
                if seen.last() != Some(&idx.nlist) {
                    seen.push(idx.nlist);
                }
            }
            assert_eq!(
                seen,
                [2, 8, 16],
                "retrains at 1,000 and 4,000, none at 16,000"
            );
            // Codes survive a re-list: a stored vector is among its own candidates.
            let q = src.vector(123);
            let got = idx.search(&q, 1, None, &|_| true, &mut Counters::default());
            assert!(got.contains(&123), "{got:?}");
        }
    }
}
