# Benchmarking thoth-server on MS MARCO

How to run thoth-bench's `api` workload against a `thoth-server` on MS MARCO v2 passages
(mxbai-embed-large-v1 embeddings, 1024 dims), and how to watch the Server's ingest with the
admin endpoint `GET /stats` while the run goes. Every command below was run as written, at
100,000 documents on a laptop, Server and bench on the same machine (2026-11-23). The outputs
shown are from that smoke run. They are not benchmark numbers: other test runs shared the
machine at the time. Section 10 is the same procedure on the project's hosts at 1M and 4M
documents (Server on plexsrv, bench on everest, 2026-11-23): those are the reference numbers.
The 10M results of this procedure on a 16 vCPU droplet are in `docs/performance/performance.md`.

## 0. What it measures, and what it does not

The `api` workload (`thoth-bench/src/api.rs`, README section "api") drives the Server over HTTP
as a client would. It creates the Collection `bench`, ingests through the batch endpoint, waits
until every Shard has indexed what it committed, runs a mix of text, vector, hybrid and
filtered searches, first as a closed loop and then as an open loop, and reports throughput and
latency percentiles per phase.

It ends with **vector recall@10**: the Server's top 10 for each query compared with the exact
inner-product neighbours among the documents stored. That measures how well the ANN index
approximates an exhaustive search. It is **not** retrieval quality: MS MARCO's qrels are never
read, and no MRR or nDCG is computed. For relevance against the qrels (MRR@10, nDCG@10, R@1000
of BM25, vector, hybrid and MaxSim rerank), use the nre.10 harness: `thoth-bench/examples/relevance.rs`
with `thoth-bench/scripts/nre10-*.py` (`nre10-run.sh`, `nre10-eval.py`). That one runs at the
engine level, not through the API.

## 1. Hosts

- **Numbers worth keeping need the Server on its own machine** and the bench on another
  (README, "api"): the bench encodes 1024 dims per document, parses answers and spins a pacing
  thread, and on the same machine it takes cores, memory and page cache from the Server.
- The project's split: the Server alone on plexsrv (the host whose numbers are kept), the bench
  on everest (wired GbE, ~0.6 ms). The bench reads the real set (`base.fbin` is 4 GB at 1M
  documents), the Server does not: convert on plexsrv, where the corpus is, then copy the set
  to everest by running the copy on everest (everest reaches plexsrv over ssh, not the other
  way): `rsync -a plexsrv:<set dir>/ <everest set dir>/`, with plexsrv's address as everest
  knows it.
- A same-machine run like the one below is a smoke test of the procedure only.

Paths are variables here. Set them on each host:

```bash
REPO=~/thoth-ng                 # the checkout
CORPUS=<nre10 corpus dir>       # nre10-corpus.py's OUT_DIR; on plexsrv ~/datasets/msmarco-v2/nre10-nested-corpus
MXBAI=<mxbai dir>               # msmarco-v2-mxbai.py's OUT_DIR; on plexsrv ~/datasets/msmarco-v2/mxbai-embed-large-v1-10m
SET=<new dir>                   # the api real set this runbook writes
SRV=<server dir>                # the Server's config, keys, log and data
API=127.0.0.1:18080             # the Server's api_bind, as the bench reaches it
ADMIN=127.0.0.1:18081           # the Server's admin_bind, polled on the Server's host
```

## 2. Data

The pipeline has four steps. The first two already ran on plexsrv (thoth-ng-nre.10); their
docstrings have the details.

1. **Embeddings** (`scripts/msmarco-v2-mxbai.py`, GPU): unit-norm 1024-dim fp16 rows of a 10M
   subset of the ColBERTv2 selection (`emb_SS.f16`, `pids_SS.txt`), and the dev, TREC DL 2021
   and 2022 queries with the model's query prompt (`queries_{dev,2021,2022}.{tsv,f16}`).
2. **Nested corpus** (`scripts/nre10-corpus.py`): one order of 9,966,682 passages whose first N
   are the corpus of size N, every qrels-relevant passage first, the rest a uniform sample.
   `corpus.tsv` (`pid<TAB>text`), `corpus.f16` (rows in the same order), `corpus.json` (written
   last: it marks a complete corpus).
3. **Conversion** to the api workload's layout (`scripts/msmarco-api-set.py`, below).
4. **Truth files** for recall at 1M or more (`examples/vector_truth.rs`, below).

### Conversion

`msmarco-api-set.py` writes the first N passages and one query set into a new directory:

| File | From | Content |
|---|---|---|
| `base.fbin` | `corpus.f16` | u32 rows, u32 dims, f32 rows: N × 1024 |
| `queries.fbin` | `queries_<set>.f16` | every query's row |
| `corpus.jsonl` | `corpus.tsv` | `{"_id": pid, "title": "", "text": passage}` per line |
| `queries.jsonl` | `queries_<set>.tsv` | `{"_id": qid, "title": query, "text": ""}` per line |

The bench reads only `title` and `text` (`_id` keeps the pid and qid for a reader): a document's
text is title, newline, text, and a text query is the title.

It checks that the fp16 files are whole rows, that each tsv has as many lines as its rows
(`corpus.tsv` at least N), that every value is finite, that every query has text, and that
`corpus.json`'s `n` equals `corpus.f16`'s rows. It refuses an output directory that is not new
or empty, or that lies inside an input. It streams 64Ki rows at a time and renames each file
from `.tmp` when it is complete. The dataset files are untrusted: run it with `python3 -I`, from
a directory other than the inputs. It needs numpy.

```bash
cd "$(dirname "$SET")"
python3 -I "$REPO/thoth-bench/scripts/msmarco-api-set.py" --self-check
python3 -I "$REPO/thoth-bench/scripts/msmarco-api-set.py" "$CORPUS" "$MXBAI" "$SET" --docs 1e5
```

```text
self-check ok
note: no .../corpus/corpus.json (nre10-corpus.py writes it last, marking a complete corpus)
queries: 3903 of dev
base: 100000 of 100000 passages, 1024 dims -> .../set-100k
```

(The note is from the local slice, which has no `corpus.json` of its own. On plexsrv's corpus
it is present and checked.)

- `--queries 2021` or `2022` takes TREC DL's 477 or 500 queries instead of dev's 3,903. Each
  set needs at least 100 queries for the recall.
- A set of N serves any run with `docs` up to N: document `i` is row `i` and line `i`. Convert
  once at the largest size you will run. The sizes on disk are `base.fbin` 4,096 bytes per
  passage (1M: 4.1 GB, 4M: 16.4 GB, all 9,966,682: 40.8 GB) and `corpus.jsonl` about 270.
- 1M and 4M are nre.10's corpus sizes, and the nested order makes them prefixes of the same
  set.
- **Converted once, kept on everest:** `~/Virtual_Machines/msmarco-api-set` holds all
  9,966,682 passages with the dev queries, `gt-ip-k10-4M.ibin` and, once computed,
  `gt-ip-k10-9966682.ibin` (thoth-ng-aywd.2). Point `dataset_dir` at it
  for any size and add truth files to it as you judge new sizes. Convert again only when the
  embeddings change (thoth-ng-loc3: every MS MARCO v2 passage).

### Truth files

At 100,000 documents or fewer, the bench computes the exact neighbours of the first 100
queries in-run. Above that it needs a truth file in the set for exactly the documents stored
(inner product, every query of `queries.fbin`, so recall is over all 3,903 dev queries):
`gt-ip-k10-<N>M.ibin` at a multiple of 1M (`gt-ip-k10-4M.ibin`), else `gt-ip-k10-<count>.ibin`
(`gt-ip-k10-9966682.ibin`). A count has one name only (4,000,000 is `4M`, never `4000000`),
and a run storing one document more or fewer finds no file and is not judged
(thoth-ng-aywd.2). Write the truth files into the set:

```bash
cd "$REPO"
cargo run --release -p thoth-bench --example vector_truth -- "$SET" 1000000,4000000
```

Locally, on the 100k set with size `100000` instead of the list (the file it writes,
`gt-ip-k10-100000.ibin`, is unused: the run judges in-run):

```text
gt-ip-k10-100000.ibin: 3903 queries over 100000 in 3.758261291s
```

**The full set.** The corpus has 9,966,682 passages, so there is no 10M truth: a full
ingest is `docs: 9966682` (every row of `base.fbin`), judged by `gt-ip-k10-9966682.ibin`:

```bash
cd "$REPO"
cargo run --release -p thoth-bench --example vector_truth -- "$SET" 9966682
```

```text
gt-ip-k10-9966682.ibin: 3903 queries over 9966682 in ...
```

That is 3,903 × 9,966,682 inner products of 1,024 dims (4 × 10^13 multiply-adds), on every
core, reading `base.fbin` (40.8 GB) once. It is linear in the rows, so from the 100k run
above (3.8 s on the Mac) expect about 6-7 min on the Mac, plus the read: under a minute
from local NVMe, about 6.5 min over NFS at 105 MB/s. A host with fewer cores scales up. Time
`1000000` first (a tenth of it) to calibrate. Memory stays small: the rows are mapped,
and the truth is 3,903 heaps of 10. The file is 156,128 bytes. `vector_truth` writes into
the set's directory and only reads `base.fbin` and `queries.fbin`. To keep it out of a
read-only set, give it a new directory holding symlinks to those two files, then copy the
truth file in.

Any other size can be judged the same way, e.g. `9000000` (`gt-ip-k10-9M.ibin`) or
`2500000` (`gt-ip-k10-2500000.ibin`). Re-run `vector_truth` after converting with another
query set: a truth file belongs to one `queries.fbin`.

## 3. Server

Build on each host:

```bash
cd "$REPO"
cargo build --release -p thoth-server -p thoth-bench
```

Make the keys (a key is any string on a line; the bench sends the first line of its key file)
and the config:

```bash
mkdir -p "$SRV/data"
cd "$SRV"
umask 077
openssl rand -hex 32 > management.keys
: > document.keys
```

`$SRV/thoth-server.yaml` (paths absolute):

```yaml
engine: {}
server:
  data_dir: /abs/path/to/server/data
  api_bind: 127.0.0.1:18080
  admin_bind: 127.0.0.1:18081
  max_shards_per_collection: 32
  management_key_file: /abs/path/to/server/management.keys
  document_key_file: /abs/path/to/server/document.keys
```

- On the two-host setup, set `api_bind` to an address the bench host reaches (e.g.
  `0.0.0.0:8080`) and copy `management.keys` to the bench host. Keep `admin_bind` on loopback:
  `/stats` and `/metrics` have no key, so poll them on the Server's host.
- `max_shards_per_collection` must be at least the workload's `shards`.
- `engine:` is the engine's `EngineConfig` (`thoth-bench/config/default.yaml` lists the
  defaults).

Start it detached, wait for readiness:

```bash
cd "$SRV"
nohup "$REPO/target/release/thoth-server" thoth-server.yaml >> server.log 2>&1 < /dev/null &
echo $! > server.pid
until curl -sf "$ADMIN/readyz" > /dev/null; do sleep 1; done
curl -s "$ADMIN/readyz"
```

```text
{"not_open":[],"ready":true,"starting":false}
```

The log is one JSON line per request served: 5 MB for the two 100k runs below.

On the project's hosts one benchmark runs at a time, under `flock /tmp/thoth-bench.lock`. A
Server takes the host for as long as it runs, so hold the lock for it, on a line of its own
(not after a `cd ... &&`: section 9), and release it by killing that `flock` afterwards:

```bash
nohup flock /tmp/thoth-bench.lock sleep 86400 > /dev/null 2>&1 < /dev/null &
# ... the runs ...
kill $(pgrep -f "flock /tmp/thoth-bench.loc[k] sleep 86400")
```

## 4. Workload

`thoth-bench/config/api-msmarco.yaml` is the 1M run: copy it, set `dataset_dir` to `$SET`,
`server.url` to `http://$API` and `server.key_file` to the management key file. It keeps
`api-cohere.yaml`'s loads and even search mix so the two sets compare. MS MARCO's queries are
short questions, so the text clause is a real BM25 query. With the default `vector_form`
(base64 of fp16) the Server stores what it is sent, and the truth is over the f32 rows.

The smoke run's workload, at 100,000 documents with short loops (a few minutes in all):

```yaml
dataset_dir: /abs/path/to/set-100k
docs: 100000
dims: 1024
ingest:
  closed: { clients: 2, docs: 80000 }
  open: { rate: 10, duration: 2m, max_in_flight: 64 }
search:
  mix: { text: 1, vector: 1, hybrid: 1, filtered: 1 }
  closed: { clients: 8, duration: 20s }
  open: { rate: 20, duration: 20s, max_in_flight: 64 }
searchable_timeout: 10m
min_recall_at_10: 0.9
server:
  url: http://127.0.0.1:18080
  key_file: /abs/path/to/server/management.keys
  tenant: default
```

The open loop's ingest rate is `rate × batch_docs` documents a second (here 1,000/s), and its
`duration` must hold the documents the closed loop left (`(docs - closed.docs) / (rate ×
batch_docs)` s, here 20 s). If it ends first, the run still passes on the documents stored,
with a warning on stderr and in the summary (`stored N of M documents`); the report's `docs`
is then below `docs_requested`, and the recall is judged on what was stored, or not measured.
`closed.docs` may equal `docs`: the open loop then has nothing to send.

**Ingest only** (e.g. to watch `/stats`, or to fill `bench` for section 11): set both search
durations to `0s`, `closed: { clients: 8, duration: 0s }` and `open: { rate: 50, duration: 0s,
max_in_flight: 64 }`. Both search loops then send nothing (at `0s`, an open loop's `rate` and
`max_in_flight` may also be 0). The wait until searchable still runs
(one probe every 100 ms), and so does the recall at a size with a truth file (3,903 searches in
a row, about half a minute).

## 5. Run, with `/stats` logged

On the Server's host, log `/stats` every 5 s as JSON lines, each with a timestamp. Run the
bench (on its own host in a real run). Stop the poller afterwards:

```bash
while :; do
  curl -sf "$ADMIN/stats" | jq -c '{at: (now | todate)} + .'
  sleep 5
done > run2-stats.jsonl &
POLL=$!

"$REPO/target/release/thoth-bench" \
  --config "$REPO/thoth-bench/config/default.yaml" \
  --workload api \
  --workload-config api-msmarco-100k.yaml \
  --report run2.json 2> run2.log
echo "thoth-bench exit=$?"
kill $POLL
```

Without `jq` on the Server's host (plexsrv has none), write the same lines with the shell and
summarise them with `jq` elsewhere (section 7's commands, after copying the file):

```bash
while :; do
  s=$(curl -sf "$ADMIN/stats") && printf '{"at":"%s",%s\n' "$(date -u +%FT%TZ)" "${s#\{}"
  sleep 5
done > run2-stats.jsonl &
```

`--config` is read and unused when `server.url` is set. Leave out `--data-dir`. The exit status
is 1 on a transport error, an answer other than 200 or 429, or a recall under
`min_recall_at_10`. The summary (stderr, here `run2.log`), from the smoke run:

```text
api: Server http://127.0.0.1:18080, 100000 docs stored, searchable 4.6 s after ingest; recall@10 0.9900 over 100 queries (exact)
api: ingest, closed loop: 800 requests in 29.1 s (27.5/s), 80000 docs (2751/s); latency ms p50 70.40 p90 100.56 p99 136.59 ...; answers {200: 800}, 0 retries after 429, 0 dropped, 0 transport errors, 0 incomplete
api: ingest, open loop: 200 requests in 20.0 s (10.0/s), 20000 docs (1000/s); latency ms p50 42.41 p90 64.52 p99 500.27 ...
api: search, closed loop: 7613 requests in 20.0 s (380.4/s), 0 docs (0/s); latency ms p50 18.87 p90 39.08 p99 55.82 ...
api: search, open loop: 400 requests in 20.0 s (20.0/s), 0 docs (0/s); latency ms p50 5.91 p90 12.72 p99 21.75 ...
```

## 6. Reading the report

`--report` holds the same numbers as JSON: per phase (`ingest`, `search`) and loop (`closed`,
`open`), `requests`, `documents`, `seconds`, `documents_per_s`, `latency_s` (`p50` to `max`),
`status` (answers by code), `retries_429`, `dropped`, `transport_errors`, `incomplete`. At the
top it has `docs` (stored), `docs_requested`, `searchable_seconds` (`null` if the run ended
before the Shards were searchable), `recall_at_10`,
`recall_queries`, `recall_truth` (`exact`, `ground truth file` or `none`) and `failures`.

**Recall against nprobe** (thoth-ng-aywd.1). With `recall_nprobes: [32, 64, 128, 256, 512]`
in the workload, the recall pass runs once at the Server's default width (`recall_at_10`, the
one judged against `min_recall_at_10`), then once per value with that `vector.nprobe` on every
recall search. The report adds `recall_at_10_by_nprobe`, e.g. `{"32": 0.91, "64": 0.95}`
(keys are strings in JSON: `jq '.recall_at_10_by_nprobe["64"]'`), and the summary one line
per value:

```text
api: recall@10 0.9000 at nprobe 32 over 3903 queries (ground truth file)
```

Without a truth for the documents stored, none of these run. Each value is 3,903 more
searches in a row. Values above 512 are refused when the workload is read. A Server whose
`vector.max_nprobe` is lower than a value refuses that search, and the run fails.

```bash
jq '{docs, recall_at_10, recall_truth, searchable_seconds, failures,
     ingest: (.ingest | map_values({documents, seconds, documents_per_s,
                                    p99_ms: (.latency_s.p99*1000), retries_429}))}' run2.json
```

```json
{
  "docs": 100000,
  "recall_at_10": 0.99,
  "recall_truth": "exact",
  "searchable_seconds": 4.60415575,
  "failures": [],
  "ingest": {
    "closed": { "documents": 80000, "seconds": 29.082361583, "documents_per_s": 2750.8082440857806, "p99_ms": 136.593334, "retries_429": 0 },
    "open": { "documents": 20000, "seconds": 20.000006, "documents_per_s": 999.99970000009, "p99_ms": 500.27054100000004, "retries_429": 0 }
  }
}
```

The closed loop's `documents_per_s` is the peak ingest for that many clients. The open loop's
is the rate you set. What to read there is its latency, counted from when each request was due.

## 7. `/stats`

```bash
curl -s "$ADMIN/stats" | jq .
```

```json
{
  "documents_ingested": 200000,
  "ingest_docs_per_second": {
    "avg_15m": 795,
    "avg_5m": 795,
    "current": 0
  },
  "searches_per_second": {
    "avg_15m": 9,
    "avg_5m": 27,
    "current": 46
  },
  "searches_served": 8213,
  "uptime_seconds": 251
}
```

- `documents_ingested`: the Puts acknowledged by `POST .../documents` and `PUT
  .../documents/{pk}` since the Server started. An update counts again, and a delete does not
  subtract. A retry whose Op id appended nothing is not counted, so the bench's retries after a
  429 (same Op id) are not counted twice. Dropping a Collection does not reset it (above,
  200,000 after two 100k runs).
- `ingest_docs_per_second.current`: documents over the last 10 s, divided by 10.
- `avg_5m`, `avg_15m`: over the last 300 s and 900 s. While the Server has been up less than
  the window, they divide by the uptime instead, so they include the idle time before the run
  (and any earlier run since the start).
- `searches_served`: the searches answered 200 since the Server started, each page of a paged
  search counted once. A search refused with 429 (over `max_searches_in_flight`) or 400, or one
  that failed, is not counted, so during a search-load run it is the successful searches, and
  the tool's 429 resends are not counted twice.
- `searches_per_second`: the same three windows as the ingest rates (`current` over 10 s,
  `avg_5m`, `avg_15m`), over searches answered.
- `uptime_seconds`: since the Server opened its Coordinator, recovery included.
- The rates and the uptime are rounded to whole numbers. A search rate under 0.5 a second shows
  as 0. The `ingest_rate` below divides by an
  uptime difference, so over a window of under a minute it is off by up to a few percent.
- Everything resets when the Server restarts. Until the Coordinator is open, `/stats` answers
  503 `{"starting": true}`.

Design: `docs/design/api-layer-design.md` section 6.9.

**Live view.** Print one line every 2 s (stop it with Ctrl-C):

```bash
while sleep 2; do curl -s "$ADMIN/stats" | jq -c '{docs: .documents_ingested, now: .ingest_docs_per_second.current}'; done
```

```text
{"docs":200000,"now":0}
{"docs":200000,"now":0}
```

Full-screen, with thousands separators (`thoth-bench/scripts/commas.jq`; the separators make
the numbers strings, so keep it for display):

```bash
watch -n 2 "curl -s $ADMIN/stats | jq -f $REPO/thoth-bench/scripts/commas.jq"
```

```json
{
  "documents_ingested": "9,966,682",
  "ingest_docs_per_second": {
    "avg_15m": "10,147",
    "avg_5m": "1,094",
    "current": "0"
  },
  "uptime_seconds": "1,696"
}
```

**The logged time series** (section 5), from the smoke run, 5 of its 20 lines, rates
rounded: the closed loop from 20:13:24 to about 20:13:54, then the open loop at 1,000/s.

```text
{"at":"2026-11-23T20:13:19Z","documents_ingested":100000,"ingest_docs_per_second":{"avg_15m":740.01,"avg_5m":740.01,"current":0.0},"uptime_seconds":135.132}
{"at":"2026-11-23T20:13:34Z","documents_ingested":130900,"ingest_docs_per_second":{"avg_15m":871.37,"avg_5m":871.37,"current":2682.27},"uptime_seconds":150.222}
{"at":"2026-11-23T20:13:44Z","documents_ingested":159100,"ingest_docs_per_second":{"avg_15m":992.74,"avg_5m":992.74,"current":2804.25},"uptime_seconds":160.263}
{"at":"2026-11-23T20:14:04Z","documents_ingested":192400,"ingest_docs_per_second":{"avg_15m":1066.87,"avg_5m":1066.87,"current":996.0},"uptime_seconds":180.34}
{"at":"2026-11-23T20:14:54Z","documents_ingested":200000,"ingest_docs_per_second":{"avg_15m":867.43,"avg_5m":867.43,"current":0.0},"uptime_seconds":230.565}
```

**Summarise it.** Take the peak `current`, the documents this run added, the rate between the
last sample before ingest and the first sample after it, and the 5-minute average at the end:

```bash
jq -s '
  (first.documents_ingested) as $d0 | (last.documents_ingested) as $d1
  | (map(select(.documents_ingested == $d0)) | last) as $a
  | (map(select(.documents_ingested == $d1)) | first) as $b
  | { samples: length,
      documents: ($d1 - $d0),
      peak_current: (map(.ingest_docs_per_second.current) | max),
      ingest_rate: (($d1 - $d0) / ($b.uptime_seconds - $a.uptime_seconds)),
      avg_5m_at_end: last.ingest_docs_per_second.avg_5m,
      uptime_at_end: last.uptime_seconds }' run2-stats.jsonl
```

```json
{
  "samples": 20,
  "documents": 100000,
  "peak_current": 2804.25,
  "ingest_rate": 1809.627216793341,
  "avg_5m_at_end": 867.4343460629324,
  "uptime_at_end": 230.565
}
```

**Compare with the bench's report:**

```bash
jq '.ingest | {closed_docs_per_s: .closed.documents_per_s, open_docs_per_s: .open.documents_per_s,
               overall: ((.closed.documents + .open.documents) / (.closed.seconds + .open.seconds))}' run2.json
```

```json
{
  "closed_docs_per_s": 2750.8082440857806,
  "open_docs_per_s": 999.99970000009,
  "overall": 2037.3915302862379
}
```

How to read them side by side:

- `peak_current` (2,804/s) matches the closed loop's `documents_per_s` (2,751/s) once the closed
  loop lasts well over 10 s. A shorter loop never fills a 10 s window: see section 9.
- `ingest_rate` (1,810/s) is below the bench's `overall` (2,037/s) because the 5 s sampling
  widens the window by up to 10 s (55 s against 49 s). Poll faster for a closer figure.
- `avg_5m_at_end` is 200,000 documents over 230 s of uptime: both runs and the idle time.
  It equals the run's average only on a Server started just before the run, and a 5-minute
  average only after 5 minutes of uptime. Compare runs on `current` and on deltas of
  `documents_ingested`, or restart the Server before each run.
- `documents` equals the bench's `docs` when no 429 retry appended anything twice.

**Prometheus.** The same count is on `/metrics` as a counter. `rate()` over it gives the ingest
rate without the uptime caveat:

```bash
curl -s "$ADMIN/metrics" | grep documents_ingested
```

```text
# TYPE thoth_api_documents_ingested_total counter
thoth_api_documents_ingested_total 200000
```

Which files a search reads, and how much, is on `/metrics` too:
`thoth_fs_read_bytes_total{kind,group}` and `thoth_fs_reads_total{kind,group}`, logical reads
(page-cache hits count) by file kind and thread group, `group="search"` for a search's reads
wherever they run (`docs/design/api-layer-design.md` section 13):

```bash
curl -s "$ADMIN/metrics" | grep 'thoth_fs_read_bytes_total{group="search"'
```

## 8. Between runs, and cleanup

The Collection must be new for each run: the bench creates `bench` and needs the answer 201,
so while an earlier run's `bench` exists, or is still being dropped, the Server answers 409 and
the run fails at once. Drop `bench` and wait until it is gone (the drop answers 202 with
`"state": "dropping"`):

```bash
KEY=$(head -1 "$SRV/management.keys")
C="http://$API/v1/tenants/default/collections"
curl -s -X DELETE -H "Authorization: Bearer $KEY" "$C/bench" | jq -c '{name, state}'
until [ "$(curl -s -H "Authorization: Bearer $KEY" "$C" | jq '[.collections[] | select(.name == "bench")] | length')" = 0 ]; do sleep 1; done
echo "bench dropped"
```

```text
{"name":"bench","state":"dropping"}
bench dropped
```

Stop the Server with SIGTERM: it stops taking requests, lets those in flight finish and exits 0.

```bash
kill -TERM "$(cat "$SRV/server.pid")"
while kill -0 "$(cat "$SRV/server.pid")" 2>/dev/null; do sleep 1; done
tail -1 "$SRV/server.log" | jq -c '{level, message: .fields.message}'
```

```text
{"level":"INFO","message":"the Server stops: requests in flight may finish"}
```

Delete `$SRV/data` to start the next Server empty. Keep `$SET` and its truth files.

## 9. Troubleshooting (hit while writing this)

- **`peak_current` far under the bench's closed-loop rate.** With 8 clients the 60,000-document
  closed loop took 5.6 s (10,642/s). `/stats` sampled every 5 s never saw it whole: its peak
  `current` was 6,260/s. The 10 s window needs a closed loop of 15 s or more. At 100k that
  means fewer clients (2 above), at 1M it is long enough as configured.
- **The pid file names a shell, not the Server.** `cd "$SRV" && nohup thoth-server ... & echo
  $! > server.pid` backgrounds the whole `cd && nohup` list, so `$!` is a subshell. A SIGTERM
  to it leaves the Server running. Run the `cd` on its own line, as in section 3. Then check
  with `ps -o comm= -p "$(cat server.pid)"`.
- **`base.fbin has 100000 rows for 1000000 docs ... and queries.fbin 3903 of the 100 the recall
  needs`.** `docs` is above the set's N: convert a larger set (the second half of the message is
  the soak's wording and only states the query count). It also shows the config parsed.
- **`avg_5m` low at the start of a run.** It divides by the uptime while that is under 5 min,
  and the uptime includes the idle time before the bench started (section 7).

## 10. Reference run: plexsrv and everest, 1M and 4M (2026-11-23)

The procedure above on the project's hosts, at `a0e2535` (main), engine defaults (`engine: {}`).
The Server alone on plexsrv (12 cores, 31 GB), `api_bind` on the LAN, `admin_bind` on loopback;
the bench on everest (wired GbE). One Server took both runs, `bench` dropped in between.

**Data, on plexsrv.** The converter's self-check, then the first 4M passages with the dev
queries in 78 s (`--docs 4000000`; the 1M run uses the same set). `vector_truth` for
`1000000,4000000`: 150 s and 592 s. The set is 17 GB; everest pulled it in 2.5 min (`rsync -a`
run on everest).

**The runs** (`api-msmarco.yaml` with paths set; at 4M `docs: 4000000` and
`ingest.closed.docs: 3500000`, the open loop's 500,000 unchanged):

| | 1M | 4M |
|---|---|---|
| recall@10, 3,903 dev queries (truth file) | 0.9838 | 0.9743 |
| ingest, closed loop, 8 clients | 36,314 docs/s, p99 38 ms | 26,010 docs/s, p99 176 ms |
| ingest, open loop at 2,000 docs/s | p99 18 ms | p99 33 ms |
| searchable after ingest | 3.7 s | 1.4 s |
| search, closed loop, 8 clients | 731/s, p50 11 ms, p99 20 ms | 195/s, p50 42 ms, p99 65 ms |
| search, open loop at 50/s | p99 5.3 ms | p99 19 ms |

Every answer was 200: no 429, no transport error, nothing dropped or incomplete.

**`/stats` against the report** (section 7's `jq`, the log copied off plexsrv):

| | 1M | 4M |
|---|---|---|
| `documents` (this run) | 1,000,000 | 4,000,000 |
| `peak_current` | 35,748/s | 36,683/s |
| bench closed loop | 36,314/s | 26,010/s |
| `ingest_rate` vs bench `overall` | 3,768 vs 3,791/s | 10,241 vs 10,401/s |

- `documents_ingested` read exactly 5,000,000 after both runs, as did
  `thoth_api_documents_ingested_total` on `/metrics`: 0 retries, and nothing counted twice.
- At 4M the peak is above the closed loop's average: `current` held about 36,000/s for the
  first 30 s, then about 24,000/s for the rest of the 134 s loop (most likely the freshness
  throttle, ADR-0007, once indexing fell 30 s behind: inferred from the timing, the
  throttle's own metrics were not read), then exactly 2,000/s in the open loop. The
  report's one closed-loop figure averages that over; the `/stats` log shows it.
- At 1M the closed loop lasted 13.8 s, a little under section 9's 15 s, and one 10 s window
  still fell inside it.
- A restart after the runs (SIGTERM: stopped in 0.2 s, "the Server stops: requests in flight
  may finish"): the first poll, 70 ms after the start, answered 503 `{"starting":true}`, the
  next 200 with every field 0, `uptime_seconds` from 0, and the `/metrics` counter at 0.

## 11. Retrieval under load: latency as concurrent users increase

`search-load` (`thoth-bench/src/bin/search-load.rs`, `thoth-bench/src/search_load.rs`,
thoth-ng-j1d9) only searches. It runs X users against a Server for a fixed time and summarises
the latency they saw. Each run uses one concurrency level. A sweep is a shell loop (below).

**Prerequisites.** A Server holding the `bench` Collection from an ingest run (sections 3 to 5;
do not drop it, section 8), and on the bench's host the set that run used (`$SET`). The
Server does not embed text, so vector and hybrid searches send `queries.fbin`'s precomputed
query embeddings. Text and hybrid searches send `queries.jsonl`'s titles. Title i and row i
are the same dev query. No engine config is read.

```bash
cargo build --release -p thoth-bench --bin search-load
"$REPO/target/release/search-load" --url "http://$API" --key-file "$SRV/management.keys" \
  --set "$SET" --mode hybrid --users 8 --duration 60s --json load-hybrid-8.json
```

Flags: `--url` (several, comma-separated, such as a cluster's Nodes, are searched in turn, each
checked by a first search; thoth-ng-yyyx.25), `--key-file` (a management key on its first line), `--set`, `--mode
bm25|vector|hybrid`, `--users`, `--duration` (`60s`, `2m`), and optionally `--cycle` (`1s`,
below), `--warmup` (`0s`, below), `--tenant` (`default`), `--collection` (`bench`), `--top-k` (10),
`--nprobe` (absent: the Server's default width), `--seed` (42), and `--json <out.json>`.
`--nprobe N` sets `vector.nprobe` on every request with a vector clause (`vector` and
`hybrid`; `bm25` has none and ignores it), 1 to the Server's `vector.max_nprobe` (512 by
default). A value above it fails the first search (exit 1); 0 is a bad command line
(thoth-ng-aywd.1).
`bm25` sends the text clause only, `vector` the vector clause only (field `embedding`), and
`hybrid` both in one request, fused by the Server. A bad command line exits 2 with the usage.
Before the timed period, one search must answer 200. A wrong key, Collection or dimension
count exits 1 with the Server's message.

**How a request is counted.**

- Each user picks a query uniformly at random (seeded), sends it and waits for the answer,
  then sends the next 1 s after the last send, like a person reading the results. A search
  answered in 200 ms is followed 800 ms later; one answered in more than 1 s is followed at
  once. So a user sends at most one search a second, and `requests_per_s` stays near `users`
  until searches take over 1 s, then falls as they slow down. `--cycle` sets the 1 s.
  `--cycle 0s` removes the pause for a stress test: each user sends its next search as soon as
  the last is answered, so N users keep N searches in flight at all times.
- Users start spread evenly over the first cycle: user i starts i/users of a cycle in. So the
  searches arrive at a steady `users` a second from the start, not in one burst each second.
  A Server stall longer than the cycle bunches them up again: every user whose answer it held
  sends its next search the moment it ends. Read a latency spike after a stall with that in
  mind.
- `--warmup 30s` runs the same load for 30 s before the timed period without counting it, e.g.
  to fill the Server's caches first. A search first sent during the warmup counts nowhere, even
  if it is answered after the warmup ends.
- A 429 is waited out (its `Retry-After`, 1 s if absent) and the same search is resent until
  it gets another answer. The request counts once. Its latency runs from the first send and
  includes the waits.
- Any other status, a transport error, or a send unanswered within 60 s makes the request
  unsuccessful. It is counted by why and not resent, and the run goes on. The 60 s is fixed. It
  is above the Server's default `request_deadline` (30 s, answered 504), so it only catches a
  dead peer.
- At the deadline, no new request starts. Requests in flight finish and count. A request whose
  `Retry-After` wait would end past the deadline stops at the deadline and counts as
  unsuccessful (`deadline`).

**The summary** (stdout, in aligned blocks with thousands separators; `--json` writes the same
fields as numbers):

- the parameters: `server`, `tenant`, `collection`, `mode`, `users`, `duration_s`, `cycle_s`, `warmup_s`,
  `top_k`, `nprobe` (`null` when absent or in `bm25` mode; the first line ends `, nprobe N`
  when set), `seed`, `queries` (loaded);
- `requests` (sent, each counted once), `successful`, `successful_pct`;
- `requests_per_s`: `requests` divided by `seconds`, the time from the start of the timed
  period to the deadline, or to the last answer when requests in flight at the deadline finish
  after it;
- `latency_ms` over the successful requests: `min`, `max`, `avg`, `p50` (median), `p80`, `p90`,
  `p99`, nearest rank;
- `answers_429` (429 answers received, each followed by a resend), `failures` (unsuccessful
  requests by status, or `timeout`, `transport error`, `deadline`, `200 unreadable`), and
  `incomplete` (successful searches answered `incomplete`).

From the test's 300-document set on a laptop (`tests/api.rs`, not a benchmark):

```text
search-load   hybrid, 4 users for 1 s, cycle 1 s, warmup 1 s, top_k 10
Server        http://127.0.0.1:51860, tenant default, Collection bench
Queries       100, seed 42

Requests      over 1.00 s: the duration, plus answers after the deadline
  sent                   4
  successful             4  100.00 %
  per second           4.0
  429 answers            0  each waited out, the same search resent
  unsuccessful           0
  incomplete             0

Latency, ms   successful searches, from the first send, 429 waits included
  min                 5.28
  avg                 5.89
  p50 (median)        5.77
  p80                 6.32
  p90                 6.32
  p99                 6.32
  max                 6.32
```

**A sweep**, one JSON per level, then p50 and p99 by users. At one search a second each, the
levels go well past the search rate the Server holds (section 10: 195/s to 731/s on plexsrv):

```bash
for u in 1 10 50 100 200 400 800; do
  "$REPO/target/release/search-load" --url "http://$API" --key-file "$SRV/management.keys" \
    --set "$SET" --mode hybrid --users "$u" --duration 60s --json "load-hybrid-$u.json" || break
done
jq -sr '(["users","req/s","p50_ms","p99_ms","ok_%"] | @tsv), (sort_by(.users)[] | [.users, (.requests_per_s|round), .latency_ms.p50, .latency_ms.p99, .successful_pct] | @tsv)' load-hybrid-*.json
```

Run it from the bench's host (section 1). On the same machine, the users' threads take cores
from the Server, and the latency includes that contention.

**Reference sweep: plexsrv and everest, ~10M documents (2026-11-24).**
- **Setup:**
  - The Server ran alone on plexsrv (12 cores) at `b33a02b` (main), with engine defaults.
  - `bench` was filled by the api workload with every passage of the nested corpus:
    `docs: 9966682`, `ingest.closed.docs: 9466682`.
  - search-load ran on everest, with a `cargo test` loop running beside it.
- **Each level:** 60 s after a 10 s warmup, `--cycle 1s`, `top_k` 10.

The table gives p50 / p99 in ms, with the Server's CPU over the timed minute in brackets
(cores of 12):

| users | bm25 | vector | hybrid |
|---|---|---|---|
| 1 | 2.9 / 14 (0.0) | 7.5 / 9.2 (0.0) | 9.1 / 20 (0.1) |
| 10 | 2.5 / 7.7 (0.1) | 7.4 / 9.2 (0.4) | 8.5 / 13 (0.5) |
| 50 | 2.5 / 8.5 (0.6) | 7.0 / 9.0 (2.1) | 7.9 / 14 (2.6) |
| 100 | 2.4 / 8.7 (1.2) | 6.9 / 11 (4.2) | 8.0 / 17 (5.3) |
| 200 | 2.5 / 9.5 (2.4) | 11 / 23 (9.1) | 49 / 4,051 (10.2) |
| 400 | 2.7 / 12 (4.9) | 58 / 9,083 (10.3) | 75 / 14,086 (10.4) |
| 800 | 12 / 3,024 (9.4) | 68 / 23,106 (10.4) | 89 / 27,154 (10.4) |

- **Ceilings.** The Server's CPU tops out at about 10.4 of 12 cores. That happens at about
  730 searches a second for bm25, 218 for vector and 180 for hybrid.
- **CPU per search:** about 12 ms for bm25, 41 ms for vector and 52 ms for hybrid. A search is
  spread over the Shards, so its latency is below its CPU.
- **Past a ceiling the Server answers 429 rather than queueing.** Throughput stays at the
  ceiling. Each 429 waited out adds a second to that search, which is why p90 and p99 jump in
  whole seconds. Read `answers_429` before reading p99 as search time. The cap is the Server's
  `server.max_searches_in_flight`, by default 4 × `engine.cpu.max_searching_cores`, which was
  30% of the cores the Server sees when these ran (16 searches on a 16-CPU Docker VM; 50%, at
  least 2, since thoth-ng-bpwv: 32 there). Both are set in the
  Server's config (docs/operations/docker.md, "Your own config"), not in search-load. Raising only the
  first makes searches wait for a core instead of being refused.
- **Success rate:** 93.3% to 99.6% of requests were successful. The rest were still waiting out
  a 429 at the deadline (`deadline`). There was no other status, no timeout and no transport
  error.
- **No pause** (`--cycle 0s`, 8 hybrid users): 179/s, p50 44 ms, p99 72 ms. That is the hybrid
  ceiling again.
- **The fill** (the api workload):
  - Ingest, closed loop: 17,597 docs/s, p99 371 ms, with 47 answers of 429 retried.
  - Ingest, open loop at 2,000/s: p99 42 ms.
  - Searchable 3.0 s after ingest.
  - Search, closed loop (8 clients, an even mix): 214/s, p50 37 ms, p99 68 ms.
  - Search, open loop at 50/s: p99 20 ms.
- **Data size:** the Server held 29 GB of data and used 0.5 GB of memory after the run.

At hundreds of users and more, raise the open-file limit (`ulimit -n`) above the user count on
both hosts. The client holds one connection per search in flight: about `requests_per_s` times
the latency, so close to one per user once answers take near a second. Past the limit (1,024 by
default on Linux, 256 on macOS) searches fail as `transport error` on the client or are refused
by the Server. The bench host must also keep up (it encodes every body): watch its CPU, since a
saturated client measures itself.
