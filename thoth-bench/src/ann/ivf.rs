//! Today's index as the baseline through the seam: one flat IVF over the whole Shard, coarse
//! centroids and PQ codes trained by the engine's k-means into the engine's [`Codebook`]
//! (ADR-0012), `nprobe` nearest lists probed, `k × rerank` candidates. Lists are resident;
//! their file size is counted as written once. Inserts after the build are assigned and encoded
//! against the same Codebook, as Segments built after training are. Deletes are ignored: dead
//! entries are filtered by `is_live` only, as the engine does.
use super::{par, AnnIndex, Counters, Filter, Id, TopK, Vectors};
use thoth_engine::vector::kmeans::{self, Rng, Rows};
use thoth_format::{Codebook, FileHeader, Pq};

pub struct FlatIvf {
    pub nlist: usize,
    pub nprobe: usize,
    pub rerank: usize,
    /// A filtered probe widens up to this many times `nprobe` (`vector_candidate_expansion`).
    pub expansion: usize,
    /// PQ subquantizers: code bytes.
    pub m: usize,
    /// Training rows per list (the engine's `training_sample_vectors` / nlist).
    pub rows_per_list: usize,
    pub iterations: u32,
    cb: Option<Codebook>,
    /// Per list, its Ids and their codes, `m` bytes each.
    lists: Vec<(Vec<Id>, Vec<u8>)>,
    entries: u64,
}

impl FlatIvf {
    /// ADR-0012's configuration: 256 lists, nprobe 24, rerank 12, PQ 64, 32 rows per list.
    pub fn today() -> Self {
        Self {
            nlist: 256,
            nprobe: 24,
            rerank: 12,
            expansion: 4,
            m: 64,
            rows_per_list: 32,
            iterations: 10,
            cb: None,
            lists: Vec::new(),
            entries: 0,
        }
    }

    fn entry_bytes(&self) -> u64 {
        self.m as u64 + 4
    }

    fn codebook_bytes(&self) -> u64 {
        self.cb.as_ref().map_or(0, |c| c.heap_bytes() as u64)
    }
}

impl AnnIndex for FlatIvf {
    fn build(&mut self, v: &dyn Vectors, ids: &[Id], threads: usize, c: &mut Counters) {
        let dims = v.dims();
        // The sample ivf_recall drew (ADR-0012's measurement), over `ids` in place of `0..n`.
        let mut sample = Rows::new(dims);
        for j in 0..(self.rows_per_list * self.nlist).min(ids.len()) {
            let at = crate::dataset::splitmix(j as u64 ^ 0x5A) % ids.len() as u64;
            sample.push(&v.get(ids[at as usize]));
        }
        let centroids = kmeans::kmeans(
            &sample,
            self.nlist,
            self.iterations,
            &mut Rng::new(self.nlist as u64),
            threads,
        );
        let codes = kmeans::pq(
            &sample,
            self.m,
            self.iterations,
            &mut Rng::new(self.m as u64),
            threads,
        );
        let header = FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 0,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        };
        let pq = Pq::new(dims, self.m, codes).expect("1 <= m <= dims");
        let cb = Codebook::new_pq(header, 1, 1, dims as u32, centroids, pq).unwrap();
        let coded = par(ids.len(), |i| {
            let x = v.get(ids[i]);
            let mut code = Vec::with_capacity(self.m);
            cb.quantize(&x, &mut code);
            (cb.assign(&x), code)
        });
        self.lists = vec![(Vec::new(), Vec::new()); self.nlist];
        for (&id, (l, code)) in ids.iter().zip(coded) {
            let (ls, cs) = &mut self.lists[l as usize];
            ls.push(id);
            cs.extend_from_slice(&code);
        }
        self.entries = ids.len() as u64;
        c.distances += (ids.len() * self.nlist) as u64;
        self.cb = Some(cb);
        c.bytes_written += self.disk_bytes();
    }

    fn insert(&mut self, v: &dyn Vectors, id: Id, c: &mut Counters) {
        let cb = self.cb.as_ref().expect("built");
        let x = v.get(id);
        let l = cb.assign(&x) as usize;
        let (ls, cs) = &mut self.lists[l];
        ls.push(id);
        cb.quantize(&x, cs);
        self.entries += 1;
        c.distances += self.nlist as u64;
        c.bytes_written += self.entry_bytes();
    }

    fn delete(&mut self, _: Id, _: &mut Counters) {}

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
        let mut nprobe = self.nprobe;
        let mut probed = 0;
        loop {
            // nearest_lists is a prefix of a wider probe: only the new lists are scanned.
            let lists = cb.nearest_lists(q, nprobe);
            c.distances += self.nlist as u64;
            for &l in &lists[probed..] {
                let (ids, codes) = &self.lists[l as usize];
                for (&id, code) in ids.iter().zip(codes.chunks_exact(self.m)) {
                    if filter.is_some_and(|f| !f(id)) {
                        continue;
                    }
                    let d = cb.prepared_distance(&p, code);
                    c.codes_scored += 1;
                    if heap.admits(d) && is_live(id) {
                        heap.push(d, id);
                    }
                }
            }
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
        self.entries * self.entry_bytes() + self.codebook_bytes()
    }

    fn disk_bytes(&self) -> u64 {
        self.resident_bytes()
    }
}
