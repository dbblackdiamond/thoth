# Workload sensitivities: what each thoth workload is bound by

What limits ingest, the indexing that follows it, and search, and so which hardware or
configuration change helps each. It collects the runs made so far (benchmark docs, soak and
gate runs recorded in beads) and the design that explains them. Nothing here was run for this
document.

Every claim carries its basis:

- **Measured (M):** a run. The citation names the doc section or bead, the date, the host and
  the numbers.
- **From the design (D):** what the code or an ADR makes true, with the path or ADR.
- **Not measured (N):** an inference or an open point. The experiment that would settle it is
  in "Open questions" at the end.

Most numbers come from soaks at earlier commits than `main`. The code has changed since (text
search in parallel, cheaper PQ scoring, adaptive probing, rerank readers at 70% of the cores),
so the magnitudes are dated. The directions have held from one change to the next. For
current magnitudes, measured at 10M on one host and one commit, see `docs/performance.md`. For
the options named here see `docs/configuration.md`; for the bench flags,
`docs/thoth-bench-options.md`.

## Hosts

| Host | CPU | RAM | Drive | Used for |
|---|---|---|---|---|
| plexsrv | i7-8086K, 6 cores / 12 threads (the "12 cores" of the benchmark docs) | 31 GB | WD NVMe (WDS500G2X0C) | Server for the reference API runs; most soaks |
| everest | i7-10750H laptop, 6 cores / 12 threads, throttles under heat | 31 GB | Samsung 970 EVO Plus NVMe | bench client; correctness and A/B soaks. About half plexsrv's speed |
| DigitalOcean droplets #2 to #4 | Xeon Platinum 8358, 16 vCPU (one thread per core, ~2.6 GHz) | 128 GiB | local NVMe | 10M, 20M, 40M soaks (thoth-ng-cw3p, thoth-ng-o1qu) |
| Mac | M3 Max, 16 cores | 128 GiB | internal SSD | Shard sweeps (macOS fsync), Docker image checks |

Two kinds of run feed this document:

- **The API runs** (`docs/benchmark-msmarco-api.md` sections 10 and 11): the Server alone on
  plexsrv, the bench on everest over wired GbE, MS MARCO v2 passages (text ~270 bytes, a
  1024-dim vector sent as base64 of f16), engine defaults. Ingest and search run in separate
  phases, never together.
- **The soaks** (`thoth-bench` `soak` workload, README "soak"): the engine in-process, ingest
  with gets and searches running at the same time from closed-loop threads (by default 8
  ingest, 4 get and 2 search threads), generated or Cohere documents of ~1 KB payload plus one
  1024-dim vector, a quarter of Batches rewritten and some deleted. The soak's ingest rate is
  therefore the rate under mixed load, not ingest alone.

## Summary

Sensitivity: how much the workload's throughput or latency moves with that resource, within the
ranges tried. **M**, **D**, **N** as above.

| Workload | Core count | Per-core speed | Engine budget (`memory.*`) | OS page cache (RAM beyond the budget) | Drive throughput and latency | fsync latency | Network |
|---|---|---|---|---|---|---|---|
| Ingest, burst (before the throttle engages) | high, M | unknown, N | low, D | low, D | low, D | high on macOS, low on Linux NVMe, M | unknown, N (estimated near GbE) |
| Ingest, sustained (throttled to the index build) | low past ~5 free cores, M | high, M | low, M (except build shares) | low, M | low, M | low, M | low, D |
| Indexing: Segment builds, IVF training, merges | some, M | high, M | some, M (`index_build_workers`) | unknown, N | low, M | low, D | none |
| Compaction | low, M | low, M | low, D | some, M | some, M (it hurts reads, not ingest) | some, M | none |
| Search, bm25 | high, M | high, D | low, M | high once data outgrows RAM, M (confounded) | some past RAM, N | none, D | low, D |
| Search, vector | high, M | high, D | some, M (`ann_resident_bytes`) | high once data outgrows RAM, M (confounded) | some past RAM, M | none, D | low, D |
| Search, hybrid | high, M | high, D | some, M | high once data outgrows RAM, M (confounded) | some past RAM, N | none, D | low, D |
| Search, filtered | unknown, N | unknown, N | unknown, N | high for selective filters, D | some, D | none, D | low, D |
| Mixed: ingest and search together | high, M (they share the cores) | high, M | low, M | as search | as search | as ingest | as ingest |

In one line each:

- **Sustained ingest is CPU-bound in the index builds**, held there by the Ingest throttle. It
  wants fast cores, about 4 to 5 of them free, not more cores, more memory or a faster drive.
- **Search is CPU-bound while the data fits in RAM**, and scales with cores. Past RAM it also
  waits on page-cache misses. A larger engine budget helps vector search a little and text
  search not at all.
- **Under mixed load the two compete for cores**, and whichever side runs a closed loop takes
  what the other leaves.

## Ingest

### Mechanism (D)

A write goes through the Server's Coordinator to each Shard's log writer. The writer appends
the Batch's frames to the active log and calls `sync_data` (fdatasync) once per group commit
(`thoth-engine/src/log/writer.rs`, around line 356). Every Batch waiting when a sync starts
rides on the next one, so a slower sync makes larger groups, not fewer acknowledged documents,
until the device's flush rate itself is the limit. The log is sealed into a Pack in place after
256 MiB or 5 s (ADR-0008, `log.seal_size_bytes`, `log.seal_age`). A seal writes no copy.

Segments build only from sealed Packs. ADR-0007's Ingest throttle measures each Shard's
Indexing lag. Once the lag passes `search.freshness_target` (30 s) it admits Batches through a
token bucket at 90% of the measured derive rate. The Server answers a write held longer than
`server.ingest_wait` (1 s) with 429. So ingest has two regimes:

- **Burst:** until the lag reaches about 30 s, ingest runs at the log path's speed.
- **Sustained:** after that, ingest runs at the rate the index builds keep up with, whatever
  the log could take. The lag cannot fall below `seal_age` plus one Pack build, so the
  throttle rarely releases (thoth-ng-weod).

### Burst ingest

- **M, API, plexsrv, 2026-11-23 (`benchmark-msmarco-api.md` section 10):** closed loop with 8
  clients: 36,314 docs/s at 1M (13.8 s, the throttle never engaged). At 4M, `/stats` showed
  about 36,000 docs/s for the first 30 s, then about 24,000 docs/s (26,010 averaged). The
  peak was the same at both sizes: 35,748/s and 36,683/s.
- **M, engine only, plexsrv, 2026-11-07 (thoth-ng-5bq):** a 5M soak with the throttle off
  (`freshness_target: 24h`), 1, 2, 4 and 8 Shards: 34,360 to 37,714 docs/s, with 11.2 to 11.5
  of 12 threads busy at every Shard count. NVMe fdatasync took 1.7 to 2 ms. The Server's
  readers and searchers ran beside it, so the cores were not all ingest's. Throughput is flat
  with Shards because the host is CPU-saturated.
- **M, macOS, 2026-11-10 (thoth-ng-1cb):** the same sweep on an idle Mac. F_FULLFSYNC costs 4.1
  ms alone and 16 ms each at 8 threads, and the device took 200 to 311 syncs a second in all.
  Before syncs were coalesced per device: 38,537 / 26,034 / 15,532 / 11,462 docs/s for 1 / 2 /
  4 / 8 Shards. After: 39,803 / 29,238 / 26,247 / 26,243. With a slow flush, the drive's flush
  rate was the limit. On Linux NVMe it is not.
- **N, network:** a document on the API is about 3.1 KB on the wire (2,732 bytes of base64
  vector, ~270 bytes of text, the JSON around them). At 36,000 docs/s that is about 110 MB/s,
  roughly 90% of GbE's usable bandwidth. The bench ran over GbE. The API's ~36k burst may
  therefore be partly network-bound. The engine-only sweep reached the same ~35k with the host
  CPU-saturated, so the two limits are close and the runs cannot tell them apart.

### Sustained ingest

- **M, droplet #2, 16 vCPU, 10M to 40M, 2026-11-16/17 (thoth-ng-weod, thoth-ng-o1qu notes):**
  6.3k to 6.8k docs/s in every configuration, the same as plexsrv. The throttle was engaged in
  99-100% of ticks, the lag steady at about 16 s, with a capacity estimate of 8.7k seqs/s. The
  NVMe was 15-18% utilised (72 MB/s written), never over 90%. Index-build threads were running
  (state R) in 86% of samples and blocked on I/O (state D) in ~0%. Derived work used 4.1 of the 8
  indexing cores allowed, and 3 to 6 cores were idle.
- **M, everest vs plexsrv, 10M soak at `7a3a4fd`, 2026-11-06 (`bd memories host-everest`):**
  5,011 docs/s on everest against 10,026 on plexsrv, with the same ~9.5 cores busy on both.
  Commit p99 was 13.5 s against 3.8 s. Both hosts have NVMe drives of the same class, and
  everest is a laptop CPU that throttles under heat, so the halving points at per-core speed.
  That attribution is inferred: the drives also differ.
- **M, one Pack build (thoth-ng-weod, everest 2M):** a Pack's build is one Pack thread, up to 3
  text-analysis workers and vector placing helpers, about 2.3 cores in all. It feeds for ~3.7 s
  and finishes in ~4.5 s. Ingest settles where seal age plus one build keeps the lag under 10 s,
  so a shorter build (faster cores) raises ingest, and more build throughput alone does not.
  Rebalancing the build's threads (thoth-ng-uhgc, plexsrv A/B, 2026-11-24) gave no gain,
  because the indexing cores were all busy (~10.9 of 12 in total).
- **M, more indexing room did not raise ingest:** the droplet's write profile (6 build workers,
  6 idle cores) estimated 10.5k capacity but ingested 6,852 docs/s, against 6,683 for the
  default profile. Late Packs joining a lagging step (thoth-ng-fly9) gave no gain on plexsrv.
- **M, taking cores away does lower it:** nice 10 on the build threads cost 35% of ingest
  (5,403/5,137 → 3,391/3,468 docs/s) and 2.6x the lag (thoth-ng-o1qu.3, plexsrv, 10M
  read-heavy soak, 2026-11-23). With the CPU saturated by searches, the read profile's capacity
  fell to 5.1k (droplet, 2026-11-17).
- **M, the API sustained rate is higher than the soak's:** 17,597 docs/s over 9.47M documents on
  plexsrv (2026-11-24, section 11 "The fill"), with 47 answers of 429 retried. The soak gives
  6-7k on the same host. The API phase runs no gets or searches beside it, and its passages
  are a quarter of the soak's text, while text analysis is about half of build CPU
  (thoth-ng-o1qu notes). Which of the two explains the gap has not been isolated (N).

### Memory and ingest

- **M, engine budget above the default buys nothing:** droplet 20M ingested 6,617 docs/s at the
  1.5 GiB default and 6,331 at a 32 GiB budget. At 40M: 6,683 at the default, 6,842 with
  32 GiB, 6,852 with the write profile (10 GiB block cache, 8 GiB resident lists, 6 build
  workers). On plexsrv at 20M an 8 GiB budget ingested 7,449 docs/s against 7,811 at the
  default (thoth-ng-o1qu notes, 2026-11-17).
- **M, except the index-build shares:** each concurrent build holds a share of
  `memory.index_build_worker_bytes` (80 MiB). Going from 2 shares to 3
  (`memory.index_build_workers`) raised plexsrv 10M ingest from 5,914 to 7,142 docs/s
  (thoth-ng-j6d, 2026-11-09). A budget too small for 3 shares would lose that. The 512 MiB
  profile (`gate-512m.yaml`) has 2 and is informational only.
- **D, the write path holds little memory:** `memory.ingest_bytes` (80 MiB) holds one maximal
  Batch, the memtables are 32 MiB each, and the group-commit backlog is bounded by
  `log.group_commit_max_backlog_batches`. A write never waits on a cache.
- **M (cross-host, confounded), page cache:** plexsrv's 20M soaks ingest 6.7k to 7.3k docs/s
  with ~130 GB of data on 31 GB of RAM (thoth-ng-cw3p R1/D1). The droplet's 20M ingested 6.6k
  with all its data in the page cache. Data outgrowing RAM did not slow ingest. The CPUs differ,
  so this is not a clean A/B.

### Drive and ingest

- **M:** sustained ingest is not drive-bound on NVMe (droplet util 15-18%, build threads ~0% in
  D state). The Linux Shard sweep was CPU-saturated with 2 ms fdatasyncs.
- **M:** fsync latency does bound ingest when it is high. On macOS F_FULLFSYNC (4-16 ms) the
  device's flush rate capped multi-Shard ingest until syncs were coalesced (thoth-ng-1cb).
- **D, capacity rather than speed:** the API set needs about 2.9 KB per document on disk
  (29 GB at 9.97M, section 11). The soak's documents need about 6.5 KB (130 GB at 20M,
  thoth-ng-cw3p). The droplet guide (`docs/droplet-baseline.md`) asks for 305 GiB free for a
  40M soak.
- **N:** SATA SSDs, spinning disks and network block volumes with IOPS caps have not been tried.
  `docs/droplet-baseline.md` warns against network volumes for the latency gates. That warning
  is inferred, not measured.

## Indexing after ingest

Indexing is the derived work behind the throttle: Segment builds from sealed Packs (text
postings, IVF lists with PQ codes, filters, Projections), Segment merges and refreshes, Codebook
training (ADR-0015), and visibility. Sustained ingest is this work's rate, so the evidence above
applies. In addition:

- **D, CPU caps:** `cpu.max_indexing_cores` defaults to 50% of the cores (6 on 12, 8 on 16;
  `thoth-engine/src/config.rs`, thoth-ng-i2l). The number of Packs built at once follows the
  Packs sealed per step, one every 5 s, not the cap (thoth-ng-weod).
- **M, the cap binds on small hosts:** on everest (12 threads, 6 indexing cores), 39-44% of
  build steps were one-thread steps with more than one Pack lagging, mostly short of a core
  (thoth-ng-weod, 2026-11-22). On the 16 vCPU droplet derived work used 4.1 of 8.
- **M, catching up after ingest is quick at these sizes:** the API runs were searchable 3.7 s,
  1.4 s and 3.0 s after ingest at 1M, 4M and ~10M (sections 10 and 11). The throttle had kept
  the lag near 30 s, and the open loop at 2,000 docs/s let the builds catch up.
- **M, IVF training is CPU and a build share:** the trainer takes one `index_build_workers`
  share (thoth-ng-j6d). On plexsrv, Codebook versions 1 to 4 (256 to 2,048 lists) trained in
  about 15 to 90 s each in the 10M and 20M soaks (thoth-ng-ds2.46 notes). Training samples are read around
  the block cache (thoth-ng-cge). Reading them through it had added 150-250 MB of resident
  memory for seconds.
- **M, merges:** size-tiered merges (fan-in 8) run beside the builds. At 20M a tier-3 merge of
  ~16M keys took ~380 s on plexsrv (thoth-ng-cw3p). Merges compete with builds for the
  index-build shares and, before thoth-ng-nfn, could be starved by them (thoth-ng-j6d).
- **N:** how indexing slows when the Packs it reads have left the page cache (a host with
  little RAM against its ingest rate) has not been measured.

### Compaction

- **M, little CPU:** compaction used 0.04 cores in a plexsrv 10M soak (thoth-ng-ds2.46 notes,
  2026-11-08).
- **M, its writes widen read latency once data outgrows RAM:** plexsrv 4 Shards at 10M, data
  1.7x RAM, 2026-11-11 (thoth-ng-8dy). Get p99 rose from ~0.07 ms (all cached) to 1.5-2.9 ms
  as 23-29% of gets missed the page cache. The NVMe sat near 100% utilisation at ~16k reads/s.
  Ticks with a Pack compaction had a get p99 of 1.8-2.6 ms, quiet ticks 1.0-1.3 ms. Pacing the
  compaction writes made the median worse. The root cause is page-cache misses, which
  compaction's fdatasync bursts only make worse.

## Search

### Mechanism (D)

- **Admission.** A Server admits `server.max_searches_in_flight` searches. The default is 4 ×
  `cpu.max_searching_cores`, and that defaults to 30% of the cores: 3 on 12, so 12 in flight
  (`thoth-server/src/coordinator.rs`). It refuses the next search with 429 at once. The Engine
  runs `max_searching_cores` searches at a time, each sharing its work with
  `cpu.rerank_readers` threads (70% of the cores: 8 on 12).
- **Text (bm25).** The postings are read with plain positioned reads straight from the Segment
  files (`thoth-engine/src/search/read.rs`). They pass through the OS page cache and no engine
  pool, apart from the query's own bytes while it runs (thoth-ng-j8vg). The lexicon has an
  engine cache (`memory.lexicon_cache_bytes`).
- **Vector.** The query is scored against `nprobe` lists (128 at top_k 10) of PQ codes in each
  Segment. The lists come from `memory.ann_resident_bytes` when the Segment's lists file fits
  there, else from the file. The best `top_k × rerank_factor` candidates (320) are then
  reranked on their raw vectors, read from the Packs through the block cache (ADR-0009,
  ADR-0012). Work per query grows with the corpus: a fixed share of all codes is scored
  (thoth-ng-o1qu notes).
- **Hybrid** runs the text and vector clauses at once and fuses them by RRF (o1qu, 2026-11-17).
  Before that they ran one after the other.
- **Filtered.** A filter matching at most `vector.exact_filter_max_docs` (4,096) documents is
  searched exactly, one Put read from its Pack per match. Larger filters probe the lists and
  drop non-matches.

### CPU

- **M, the API ceilings, plexsrv at ~9.97M documents, 2026-11-24 (section 11):** the Server's
  CPU topped out at about 10.4 of 12 threads. That was at about 730 searches/s for bm25, 218
  for vector and 180 for hybrid. CPU per search below the ceiling was about 12 ms (bm25),
  41 ms (vector) and 52 ms (hybrid). At the ceiling, 10.4 cores divided by the rate gives
  about 14, 48 and 58 ms (my arithmetic). Past the ceiling the Server answered 429 rather than
  queueing. The Server held 29 GB of data, about all of its 31 GB of RAM, and its own RSS was
  0.5 GB.
- **M, more reader threads cut vector latency at the same CPU per search:** plexsrv 10M,
  2026-11-17 (thoth-ng-1n3k). Raising the readers from 3 to 8 cut vector p50 by 17-27% under
  ingest and 27% without it, at the same 55-58 ms CPU per search, with no measurable ingest
  cost. On plexsrv at 20M, allowing 8 searching cores (with 8 GiB of memory) took vector p50
  under ingest from 60.9 to 43.9 ms and lingering from 48.5 to 26.2 ms. Searches/s rose from
  29 to 42 (thoth-ng-o1qu notes, M8 vs M8C8). The 70% readers default comes from these runs.
- **M, the admission cap follows the cores:** in a container limited to 4 CPUs (everest,
  2026-11-24), 8 closed-loop search clients got 429s that the 12-thread host did not
  (`docs/docker.md`). That is the cap: 30% of 4 is 1 searching core, so 4 searches in flight.
  It is not a capacity measurement.
- **M, CPU per search grows with N:** on the droplet, vector CPU per clause went from 121 ms at
  20M to 232 ms at 40M, and text from 26 to 51 ms (thoth-ng-o1qu, 2026-11-17, before
  o1qu.1/.4/.5 cut both). Throughput at fixed cores therefore falls as a Collection grows.
- **M, recall costs CPU:** on everest, 10M Cohere vectors, warm cache (thoth-ng-1yy,
  2026-11-09): nprobe 64 / rerank 16 gave recall@10 0.959 at p99 11.7 ms, and 128 / 32 (the
  default) gave 0.983 at 17.4 ms.

### Memory: engine budget

- **M, resident IVF lists help vector search, more so when all fit:**
  - `ann_resident_bytes` 32 → 288 MiB (the current default): vector p50 -5%, hybrid -4%, read
    per search -39% (plexsrv, 4 Shards, 10M). At 20M on 1 Shard no measurable change, since
    288 MiB held ~20% of the lists (thoth-ng-d9ev, 2026-11-12).
  - With 1 GiB, enough for all 10M lists (678 MiB): vector p50 -23% on top of 8 readers,
    searches/s +11-13% (thoth-ng-1n3k).
  - Each list entry costs ~84 B with 1024-dim vectors (a 4-byte Ordinal and 4-bit PQ codes,
    `thoth-engine/src/config.rs`; ADR-0011's 68 B predates them), about 7.8 GiB per 100M
    documents.
- **M, a larger budget did nothing for text:** at 20M on plexsrv, 8 GiB against 1.5 GiB moved
  vector p50 -8% and text not at all (36.7 → 38.9 ms) (thoth-ng-o1qu, M8). On the droplet at
  20M, 32 GiB against 1.5 GiB gave p50 text/vector/hybrid 24/41/69 against 21/48/71 ms, with
  the hybrid p99 the same (170 vs 168 ms). With the data in the page cache either way, the
  budget only moved bytes from the page cache into pools.
- **M, a larger block cache buys nothing and once cost latency:** at 10M the block cache's hit
  ratio was 0.3-2%, since rerank candidates fall at random over tens of GB (thoth-ng-d9ev). A
  12 GiB block cache made vector p99 worse on plexsrv, through lock holds since fixed
  (thoth-ng-ybri, thoth-ng-oskj). Not re-measured since the fix.

### Memory: page cache, and the drive behind it

- **M (confounded), RAM matters once the data outgrows it:** at 20M the droplet (128 GiB, data
  in RAM) gave p50 text/vector/hybrid 21/48/71 ms and hybrid p99 168 ms. Plexsrv (31 GB, ~130
  GB of data, 238 MB/s of device reads) gave 40/67/103 ms and 242-254 ms. At 10M, where plexsrv's
  data fit, the two hosts were about equal (hybrid p50 49 vs 38 ms). The CPUs differ (16 vCPU
  at 2.6 GHz against 12 threads at 4.3 GHz, judged about equal in total), so this is not a clean
  A/B (thoth-ng-o1qu notes, 2026-11-17).
- **M, what is read from disk:** on plexsrv at 20M, reads per search fell from 46 to 6 MB when
  all the IVF lists were resident, but device reads stayed at 163-177 MB/s. They come from
  rerank frames (~1 MB per vector clause, block cache hit 1.9%) and text postings (thoth-ng-o1qu,
  M8 notes).
- **Conflicting reading:** one note reads the falling search cores at 20M as I/O waits. The
  next run, with more searching cores allowed, found search competing with ingest for CPU
  instead: the host had 9.6-10 of 12 cores busy, and lingering searches got 6.7 cores. At 40M on
  the droplet, I/O was a tail term, and per-tick disk reads showed no monotone effect on
  latency (thoth-ng-o1qu notes). Data past RAM costs latency, but how much is I/O and how much
  is CPU has not been separated.
- **N:** none of the API runs had data past RAM. The ~10M sweep held 29 GB on a 31 GB host.

### Network

- **D:** a search request is small (a 1024-dim query vector is ~2.7 KB of base64). Hits carry
  their payload fields and no vectors unless `return_vectors` names them
  (`docs/api-layer-design.md`). At 730 searches/s with a few KB per answer that is a few MB/s.
  The RTT (0.6 ms on the LAN) adds to latency, not to throughput.
- **M, the client side:** past a few hundred users the bench host's open-file limit and CPU
  become the limit (section 11). A saturated client measures itself.

## Ingest and search together

- **D, the default split is overcommitted on purpose:** 50% indexing, 30% searching and 70%
  rerank readers (`thoth-bench/config/default.yaml`, thoth-ng-i2l, thoth-ng-o1qu.2). When cores
  are idle each side gets more; under saturation the scheduler decides. `cpu.background_nice`
  (default 0) can lower the build threads' priority on Linux.
- **M, a closed-loop reader takes what ingest frees, and the reverse:**
  - Nice 10 on the builds freed CPU that the soak's searchers turned into 5-10% more searches,
    with no lower latency at equal index size, while ingest lost 35% (thoth-ng-o1qu.3).
  - Bypassing the block cache for large reranks made gets 30% faster, and the readers spent
    the gain on more reads, taking 10% from ingest (thoth-ng-8x1c, 2026-11-23).
  - On the droplet's write profile at 40M, searches got 1.82 cores and 87 ticks had a search
    over 500 ms (thoth-ng-cw3p, 2026-11-17).
- **M, more searching cores did not cost the throttled ingest:** 8 readers and 8 searching
  cores on plexsrv left ingest within run-to-run noise (6,052-6,747 → 6,159-6,284 docs/s at 10M;
  7,811 → 7,736 at 20M), because derived work used 3-4 cores whatever was allowed
  (thoth-ng-1n3k, thoth-ng-o1qu).
- **N:** the API's search ceilings were measured on a quiet Server. Under ingest, indexing takes
  about 4 cores (above), so the ceilings would be lower, roughly in proportion. Not run.

## The owner's three hypotheses

**1. "Ingestion is not dependent on memory."** Holds above the default budget, partly below
it.

- Measured: 1.5 GiB, 8 GiB and 32 GiB budgets ingest at the same rate (droplet 20M and 40M,
  plexsrv 20M). Data at 4x RAM on plexsrv ingests as fast as data in RAM on the droplet
  (cross-host, confounded).
- Measured: the budget matters where it sets the concurrent build shares
  (`memory.index_build_workers`): 3 against 2 shares was +21% (thoth-ng-j6d). A budget
  squeezed below the default's 3 shares would cost ingest.
- Not measured: a host whose RAM cannot hold the recently sealed Packs that the builds read.

**2. "Search throughput is more sensitive to the amount of memory and number of threads than
ingestion."** Holds for threads. For memory it holds only for RAM used as page cache, once the
data outgrows it.

- Threads, measured: search throughput and latency follow the cores and readers (the API
  ceilings at 10.4 cores; 3 → 8 readers -17..-27% vector p50; 8 searching cores +40%
  searches/s at 20M). Sustained ingest does not use idle cores (droplet: 3-6 idle at the same
  rate as plexsrv). Ingest follows per-core speed instead (everest half of plexsrv at the same
  busy cores).
- Memory, measured: the engine budget moves vector search 5-23% and text not at all. Ingest
  does not move with it either. RAM for the page cache cut search p50 by 30-50% at 20M when
  the data fit (cross-host, confounded). For ingest the same comparison showed no change.

**3. "Ingestion performance is mostly dependent on underlying drive speed."** Does not hold on
Linux with NVMe. It holds where fsync is slow.

- Measured: sustained ingest is bound by the index builds' CPU. The NVMe was 15-18% utilised,
  build threads were ~0% blocked on I/O, and everest ran at half plexsrv's rate with the same
  cores busy on a comparable NVMe.
- Measured: burst ingest on Linux was CPU-saturated with 2 ms fdatasyncs. On macOS, where
  F_FULLFSYNC takes 4-16 ms, the device's flush rate did cap multi-Shard ingest until syncs
  were coalesced. So fsync latency, not throughput, is the drive property that can bind.
- Not measured: SATA SSDs, spinning disks, network block volumes.

## Practical guidance

### Sizing a host

| | Ingest-heavy | Search-heavy |
|---|---|---|
| CPU | Fast cores before many cores: sustained ingest follows one Pack build's latency. About 5 cores for indexing, plus what searches need. | Cores: throughput ≈ cores busy ÷ CPU per search (at ~10M: ~14 ms bm25, ~48 ms vector, ~58 ms hybrid at the ceiling), and CPU per search grows with the Collection. |
| RAM | The default 1.5 GiB engine budget is enough. Leave the rest to the OS. | Enough for the data, or at least for what search reads: text index, IVF lists, and the Packs rerank reads at random. Raise `memory.ann_resident_bytes` until every list is resident (~84 B per entry). |
| Drive | Local NVMe for low fdatasync latency. Size it for capacity: ~3 KB per document on the API set, ~6.5 KB on the soak's. | Local NVMe matters once the data outgrows RAM (random 4-64 KiB reads). |
| Network | At burst rates the API carries ~3 KB per document. GbE is about the limit at ~36k docs/s (estimate). | Small requests and answers; LAN latency adds per request. |

### Which knob moves which limit

Details and defaults: `docs/configuration.md`.

| Knob | Moves | Evidence |
|---|---|---|
| `cpu.cores` (or `--cpus` in Docker) | Every CPU cap and the search admission cap derive from it | D: `config.rs`; M: `docs/docker.md` |
| `cpu.max_indexing_cores` (50%) | Build parallelism. Binds on ~12-thread hosts; idle cores beyond do not raise ingest | M: thoth-ng-weod |
| `cpu.max_searching_cores` (30%) | Searches run at once, and through 4× it `server.max_searches_in_flight`, the 429 point | M: section 11, `docs/docker.md` |
| `server.max_searches_in_flight` | Refuse (429) or queue past the cap: raising it makes searches wait for a core | D: section 11 |
| `cpu.rerank_readers` (70%) | Per-search fan-out of vector probes, rerank and text shares: latency at the same CPU | M: thoth-ng-1n3k, o1qu M8C8 |
| `cpu.background_nice` (0) | Trades ingest (-35%) for search throughput under a closed loop. No latency gain measured | M: thoth-ng-o1qu.3 |
| `memory.index_build_workers` (3) | Concurrent builds, merges and training, so sustained ingest | M: thoth-ng-j6d |
| `memory.ann_resident_bytes` (288 MiB) | IVF list reads per vector search | M: thoth-ng-d9ev, thoth-ng-1n3k |
| `memory.block_cache_bytes` (192 MiB) | Little: hit ratio 0.3-2% at 10M. Do not raise it for search | M: thoth-ng-d9ev |
| `vector.nprobe`, `vector.rerank_factor` | CPU per vector search against recall | M: thoth-ng-1yy |
| `vector.rerank_cache_fraction` | Keeps large-`top_k` reranks from flushing the block cache | M: thoth-ng-8x1c |
| `search.freshness_target`, `search.freshness_resume` | How long a burst runs at log speed before the throttle, and the lag held. Not the sustained rate | D: ADR-0007 |
| `server.ingest_wait` (1 s) | How long a throttled write waits before 429 | D: `docs/api-layer-design.md` |
| Shards per Collection | Ingest on one host is flat across 1 to 8 Shards on Linux (CPU-bound) | M: thoth-ng-5bq |

## Open questions

1. **Is the API's burst ingest (~36k docs/s) network-bound?** Rerun section 10's 1M ingest
   with the bench on a 10 GbE link, or on plexsrv pinned to separate cores. Log the Server's
   CPU and NIC throughput during the closed loop.
2. **Why does sustained ingest run at ~17.6k docs/s on the API set and 6-7k in the soak?** Run
   the soak on the MS MARCO set with no gets or searches (`soak-no-reads.yaml` with `real`),
   then with them. That separates document shape from concurrent reads.
3. **Ingest on slower storage.** Run a 10M default soak on a SATA SSD and on a network block
   volume, or add latency with `dm-delay`. Read docs/s, commit p99 and fdatasync time
   (`log_sync_seconds`) against the NVMe runs.
4. **Page cache vs search, unconfounded.** Same host, same code, at 10M and 20M, with the
   Server's cgroup memory limited (`systemd-run -p MemoryMax=`, thoth-ng-j8vg's plan). Read
   search p50/p99, refaults and device reads. That replaces the droplet-vs-plexsrv comparison.
5. **API search past RAM.** Repeat the section 11 sweep at a size whose data exceeds RAM, or
   under a memory limit, and compare the ceilings with the ~10M ones.
6. **API search under ingest.** Run `search-load` while an open-loop ingest runs at a fixed
   rate, and compare the ceilings with the quiet Server's.
7. **Do the search ceilings scale with cores?** Run the sweep with `--cpus 4`, `8` and `12`
   (and `server.max_searches_in_flight` raised so admission is not what binds). Then CPU per
   search and the ceiling's linearity are direct measurements.
8. **Filtered search.** The API sweep has no filtered mode. Measure selective (under 4,096
   matches) and broad filters, cold and warm.
9. **Ingest on many cores.** On a 32+ core host, does sustained ingest stay at the plexsrv rate
   (build latency) as thoth-ng-weod predicts?
10. **Budgets below the default.** A 1 GiB and a 512 MiB budget with 3 build shares, if they
    fit, to separate the shares' effect from the budget's.
11. **Indexing with Packs out of the page cache.** A memory-limited host whose RAM is smaller
    than a few minutes of ingest. Read build time per Pack and device reads.
