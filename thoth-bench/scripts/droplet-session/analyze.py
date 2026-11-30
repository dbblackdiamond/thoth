"""Droplet session results. Run with python3 -I (the files are data, nothing here imports them).

analyze.py <results dir>          the performance document's tables, over every step dir in it
                                  (session 3's <block>-<step>/, or session 2's <step>/)
analyze.py <step dir> [warmup s]  every measure of one step, per phase

A step dir holds the Server's proc.log and metrics.log (samplers.sh), server-warn.log, and
client/ (phases, ingest.log + run.json + bench.yaml, or search-<users>.log, vmstat.log, net.log).
"""
import json
import re
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

HZ = 100
DISK = re.compile(r"\s*\d+\s+\d+\s+[a-z]\S*\s+\d+(\s+\d+){10}")  # a /proc/diskstats line


def read(p):
    return p.read_text(errors="replace") if p.exists() else ""


def klass(comm):
    if comm.startswith("thoth-rerank"):
        return "rerank"
    if comm == "tokio-rt-worker":
        return "tokio"
    if comm.startswith("fjall"):
        return "fjall"
    return comm.rstrip("0123456789-") or comm


class Step:
    def __init__(self, d):
        self.d = Path(d)
        self.name = self.d.name
        c = self.d / "client"
        stamps = {}
        for line in read(c / "phases").splitlines():
            f = line.split()
            if len(f) == 2:
                stamps[f[0]] = int(f[1])
        self.warm = stamps.pop("warmup_s", None)
        self.phases = []  # (name, start, end), from X_start / X_end pairs
        for k, v in sorted(stamps.items(), key=lambda kv: kv[1]):
            if k.endswith("_start") and k[:-6] + "_end" in stamps:
                self.phases.append((k[:-6], v, stamps[k[:-6] + "_end"]))
        self.run = json.loads(read(c / "run.json") or "null")
        self.searches = {}
        for p in c.glob("search-*.log"):
            if p.stem[7:].isdigit():
                self.searches[int(p.stem[7:])] = parse_search(read(p))
        self._proc = self._metrics = None

    def window(self, phase, warm):
        name, a, b = phase
        return a + (20 if name.startswith("ingest") else warm), b

    # --- the Server host, 1 s samples
    @property
    def proc(self):
        if self._proc is None:
            self._proc = []
            cur = None
            for line in read(self.d / "proc.log").split("\n"):
                if line.startswith("@ "):
                    cur = {"t": int(line.split()[1]), "threads": [], "psi": []}
                    self._proc.append(cur)
                elif cur is None or not line:
                    continue
                elif line.startswith("cpu "):
                    cur["cpu"] = [int(x) for x in line.split()[1:]]
                elif line.startswith(("some ", "full ")):
                    cur["psi"].append(int(line.rsplit("=", 1)[1]))
                elif line.startswith("VmRSS:"):
                    cur["rss_kb"] = int(line.split()[1])
                elif line.strip().startswith("eth1:"):
                    cur["vpc_rx"] = int(line.split(":", 1)[1].split()[0])
                elif line.split(":")[0] in ("rchar", "wchar", "syscr", "syscw", "write_bytes", "read_bytes"):
                    k, v = line.split(":")
                    cur[k] = int(v)
                elif ") " in line:
                    head, rest = line.rsplit(") ", 1)
                    tid, comm = head.split(" (", 1)
                    f = rest.split()
                    cur["threads"].append((int(tid), comm, f[0], int(f[11]) + int(f[12])))
                elif DISK.match(line):
                    cur["disk"] = [int(x) for x in line.split()[3:14]]
            self._proc = [s for s in self._proc if "cpu" in s and "rchar" in s]
        return self._proc

    def vm(self, a, b):
        w = [r for r in self.proc if a <= r["t"] <= b]
        if len(w) < 2:
            return None
        s0, s1 = w[0], w[-1]
        dt = s1["t"] - s0["t"]
        d = [y - x for x, y in zip(s0["cpu"], s1["cpu"])]
        user, nice, system, idle, iowait, irq, softirq, steal = d[:8]
        cores = lambda j: j / HZ / dt
        out = {
            "vm busy cores": cores(user + nice + system + irq + softirq),
            "vm iowait cores": cores(iowait),
            "vm idle cores": cores(idle),
            "steal cores": cores(steal),
            "read syscalls MB/s": (s1["rchar"] - s0["rchar"]) / dt / 1e6,
            "write MB/s": (s1["write_bytes"] - s0["write_bytes"]) / dt / 1e6,
            "VmRSS max GB": max(s.get("rss_kb", 0) for s in w) / 2**20,
        }
        if len(s0["psi"]) == 4 and len(s1["psi"]) == 4:
            out["psi io some %"] = (s1["psi"][0] - s0["psi"][0]) / dt / 1e4
            out["psi io full %"] = (s1["psi"][1] - s0["psi"][1]) / dt / 1e4
            out["psi cpu some %"] = (s1["psi"][2] - s0["psi"][2]) / dt / 1e4
        if "disk" in s0 and "disk" in s1:
            reads, _, rsec, rms, writes, _, wsec, wms, _, busy_ms, _ = [y - x for x, y in zip(s0["disk"], s1["disk"])]
            out["disk read MB/s"] = rsec * 512 / dt / 1e6
            out["disk write MB/s"] = wsec * 512 / dt / 1e6
            out["disk read IOPS"] = reads / dt
            out["disk write IOPS"] = writes / dt
            out["disk read latency ms"] = rms / max(reads, 1)
            out["disk write latency ms"] = wms / max(writes, 1)
            out["disk util %"] = busy_ms / dt / 10
        if "vpc_rx" in s0 and "vpc_rx" in s1:
            out["VPC rx MB/s"] = (s1["vpc_rx"] - s0["vpc_rx"]) / dt / 1e6
        # Thread CPU by class: ticks at the window's end minus at its start (0 for threads born inside).
        first, seen = {}, {}
        for s in w:
            for tid, comm, st, ticks in s["threads"]:
                first.setdefault(tid, ticks if s is s0 else 0)
                seen[tid] = (comm, ticks)
        cpu = defaultdict(float)
        for tid, (comm, ticks) in seen.items():
            cpu[klass(comm)] += (ticks - first.get(tid, 0)) / HZ / dt
        states = defaultdict(float)
        for s in w:
            for tid, comm, st, ticks in s["threads"]:
                states[(klass(comm), st)] += 1 / len(w)
        out["thoth CPU cores"] = sum(cpu.values())
        return out, cpu, states

    # --- the Server's metrics, 5 s samples
    @property
    def metrics(self):
        if self._metrics is None:
            self._metrics = []
            for block in read(self.d / "metrics.log").split("@ ")[1:]:
                lines = block.split("\n")
                m = {"t": int(lines[0].split()[0])}
                for line in lines[1:]:
                    if line.startswith("thoth_"):
                        k, _, v = line.rpartition(" ")
                        try:
                            m[k] = float(v)
                        except ValueError:
                            pass
                self._metrics.append(m)
        return self._metrics

    def server(self, a, b):
        w = [m for m in self.metrics if a <= m["t"] <= b]
        if len(w) < 2:
            return {}
        dt = w[-1]["t"] - w[0]["t"]
        delta = lambda k: w[-1].get(k, 0) - w[0].get(k, 0)

        def dsum(pattern):
            return sum(delta(k) for k in {k for m in w for k in m if re.fullmatch(pattern, k)})

        def gauge(pattern, agg=lambda xs: sum(xs) / len(xs)):
            return agg([sum(v for k, v in m.items() if re.fullmatch(pattern, k)) for m in w])

        def quantile(name, q):
            buckets = {}
            for k in w[-1]:
                mm = re.fullmatch(name + r'_bucket\{le="([^"]+)"\}', k)
                if mm:
                    buckets[float(mm[1])] = delta(k)
            total = buckets.get(float("inf"), 0)
            return next((le for le in sorted(buckets) if buckets[le] >= q * total), float("inf")) if total else 0

        syncs = delta("thoth_log_syncs_total")
        turns = delta("thoth_search_turn_wait_seconds_count")
        ok = dsum(r'thoth_api_requests_total\{route="POST [^"]*/search",status="200"\}')
        bm, bh = delta('thoth_cache_misses_total{pool="block_cache"}'), delta('thoth_cache_hits_total{pool="block_cache"}')
        out = {
            "docs ingested/s": delta("thoth_api_documents_ingested_total") / dt,
            "searches 200/s": ok / dt,
            "searches 429/s": dsum(r'thoth_api_requests_total\{route="POST [^"]*/search",status="429"\}') / dt,
            "ingest 429/s": dsum(r'thoth_api_requests_total\{route="POST [^"]*/documents",status="429"\}') / dt,
            "fsyncs/s": syncs / dt,
            "fsync mean ms": delta("thoth_log_sync_micros_total") / max(syncs, 1) / 1e3,
            "fsync p99 <= ms": quantile("thoth_log_sync_seconds", 0.99) * 1e3,
            "turn wait mean ms": delta("thoth_search_turn_wait_seconds_sum") / max(turns, 1) * 1e3,
            "turn wait p90 <= ms": quantile("thoth_search_turn_wait_seconds", 0.9) * 1e3,
            "searches in flight (mean)": gauge(r"thoth_api_searches_in_flight"),
            "searching cores in use": gauge(r'thoth_cores_in_use\{work="searching"\}'),
            "indexing cores in use": gauge(r'thoth_cores_in_use\{work="indexing"\}'),
            "throttled ms/s (all Shards)": dsum(r"thoth_ingest_throttled_millis_total\{.*\}") / dt,
            "ingest lag s (Shards summed, mean)": gauge(r"thoth_ingest_lag_seconds\{.*\}"),
            "block cache miss %": 100 * bm / max(bm + bh, 1),
            "block misses/s": bm / dt,
        }
        for clause in ("text", "vector"):
            n = delta(f'thoth_search_clauses_total{{clause="{clause}"}}')
            if n:
                out[f"{clause} clause wall ms"] = delta(f'thoth_search_clause_wall_micros_total{{clause="{clause}"}}') / n / 1e3
                out[f"{clause} clause cpu ms"] = delta(f'thoth_search_clause_cpu_micros_total{{clause="{clause}"}}') / n / 1e3
        if ok:
            per = lambda pat: dsum(pat) / ok
            out["/search: lists probed"] = per(r"thoth_vector_lists_probed_total")
            out["/search: codes scored k"] = per(r"thoth_vector_codes_scored_total") / 1e3
            out["/search: rerank candidates"] = per(r"thoth_vector_rerank_candidates_total")
            out["/search: rerank pack KB"] = per(r"thoth_vector_rerank_pack_bytes_total") / 1e3
            out["/search: text docs scored"] = per(r"thoth_text_docs_scored_total")
            out["/search: postings blocks"] = per(r"thoth_text_postings_blocks_decoded_total")
            out["/search: fs read KB (group=search)"] = per(r'thoth_fs_read_bytes_total\{.*group="search".*\}') / 1e3
            for k in sorted(w[-1]):
                kind = re.fullmatch(r'thoth_fs_read_bytes_total\{group="search",kind="([^"]+)"\}', k)
                if kind and delta(k) / ok >= 100:
                    out[f"/search: fs read KB {kind[1]}"] = delta(k) / ok / 1e3
        out["fs read MB/s, all groups"] = dsum(r"thoth_fs_read_bytes_total\{.*\}") / dt / 1e6
        out["malloc_trim ms/s"] = delta("thoth_malloc_trim_micros_total") / dt / 1e3
        out["segment merges"] = dsum(r"thoth_segment_merges_total.*")
        out["compaction runs"] = dsum(r"thoth_compaction_runs_total.*")
        out["query pool peak MB (max)"] = gauge(r"thoth_pool_query_peak_bytes.*", max) / 1e6
        out["segments at end"] = sum(v for k, v in w[-1].items() if re.fullmatch(r"thoth_segments(\{.*\})?", k))
        return out

    # --- the client, vmstat (UTC timestamps) and /proc/net/dev every 2 s
    def client(self, a, b):
        ev, net, cur = [], [], None
        for line in read(self.d / "client" / "vmstat.log").split("\n"):
            f = line.split()
            if len(f) >= 18 and f[0].isdigit():
                t = datetime.strptime(f[-2] + " " + f[-1], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp()
                if a <= t <= b:
                    ev.append((int(f[12]) + int(f[13]), int(f[15])))
        for line in read(self.d / "client" / "net.log").split("\n"):
            if line.startswith("@ "):
                cur = {"t": int(line.split()[1]), "rx": 0, "tx": 0}
                if a <= cur["t"] <= b:
                    net.append(cur)
            elif cur is not None and ":" in line:
                f = line.split(":", 1)[1].split()
                if f and int(f[0]) > cur["rx"]:  # the busiest interface
                    cur["rx"], cur["tx"] = int(f[0]), int(f[8])
        out = {}
        if ev:
            out["client cpu busy %"] = sum(x[0] for x in ev) / len(ev)
            out["client iowait %"] = sum(x[1] for x in ev) / len(ev)
        if len(net) >= 2:
            dt = net[-1]["t"] - net[0]["t"]
            out["client net tx MB/s"] = (net[-1]["tx"] - net[0]["tx"]) / dt / 1e6
            out["client net rx MB/s"] = (net[-1]["rx"] - net[0]["rx"]) / dt / 1e6
        return out


def num(s):
    return float(s.replace(",", ""))


def parse_search(text):
    """search-load's text summary: mode, users, sent, req/s, p50, p99, 429 answers, unsuccessful."""
    out = {}
    m = re.search(r"search-load\s+(\w+), (\d+) users", text)
    if m:
        out["mode"], out["users"] = m[1], int(m[2])
    for key, pat in (("sent", r"\n\s+sent\s+([\d,.]+)"), ("req/s", r"\n\s+per second\s+([\d,.]+)"),
                     ("p50", r"\n\s+p50 \(median\)\s+([\d,.]+)"), ("p99", r"\n\s+p99\s+([\d,.]+)"),
                     ("429", r"\n\s+429 answers\s+([\d,.]+)"), ("fail", r"\n\s+unsuccessful\s+([\d,.]+)")):
        m = re.search(pat, text)
        if m:
            out[key] = num(m[1])
    return out


def table(head, rows):
    rows = [[f"{c:,.1f}" if isinstance(c, float) else ("-" if c is None else str(c)) for c in r] for r in rows]
    widths = [max(len(str(h)), *(len(r[i]) for r in rows)) for i, h in enumerate(head)]
    print("  " + "  ".join(str(h).rjust(w) for h, w in zip(head, widths)))
    for r in rows:
        print("  " + "  ".join(c.rjust(w) for c, w in zip(r, widths)))


def shards_of(step):
    m = re.search(r"^shards:\s*(\d+)", read(step.d / "client" / "bench.yaml"), re.M) or re.search(r"(\d+)s(-[a-z])?$", step.name)
    return int(m[1]) if m else None


def nprobe_recalls(run):
    """Whatever the report holds per nprobe (key names left to the bench), flattened."""
    found = {k: v for k, v in run.items() if "nprobe" in k and v}
    return json.dumps(found, separators=(",", ":")) if found else ""


def ingest_table(steps):
    rows = []
    for s in steps:
        r = s.run
        c = (r.get("ingest") or {}).get("closed") or {}
        ph = next((p for p in s.phases if p[0] == "ingest"), None)
        srv = s.server(ph[1], 1e12) if ph else {}  # to the samplers' end: the settled Segments
        tail = [m for m in s.metrics if m["t"] >= s.metrics[-1]["t"] - 60] if s.metrics else []
        merges_tail = sum(tail[-1].get(k, 0) - tail[0].get(k, 0) for k in tail[-1] if k.startswith("thoth_segment_merges_total")) if tail else None
        # While acknowledging only: the phase also holds the recall queries and the search mix.
        vm = s.vm(ph[1] + 3, ph[1] + c["seconds"]) if ph and c.get("seconds") else None
        rows.append([s.name, shards_of(s), r.get("docs"), c.get("documents_per_s"), c.get("seconds"),
                     r.get("searchable_seconds"), None if r.get("recall_at_10") is None else f'{r["recall_at_10"]:.4f}',
                     c.get("retries_429"),
                     vm[0]["thoth CPU cores"] if vm else None, srv.get("segments at end"), merges_tail,
                     nprobe_recalls(r)])
    table(["step", "shards", "docs", "docs/s", "ingest s", "searchable s", "recall@10", "429 retries",
           "cpu cores acking", "segments", "merges last 60s", "recall per nprobe"], rows)


def search_rows(s):
    rows, best = [], None
    warm = s.warm if s.warm is not None else 20
    for ph in s.phases:
        if not ph[0].startswith("users"):
            continue
        u = int(ph[0][5:])
        r = s.searches.get(u, {})
        a, b = s.window(ph, warm)
        vm = (s.vm(a, b) or ({},))[0]
        srv = s.server(a, b)
        ok = srv.get("searches 200/s") or r.get("req/s") or 0
        cpu = vm.get("thoth CPU cores")
        rows.append([s.name, r.get("mode"), u, r.get("req/s"), r.get("p50"), r.get("p99"), r.get("429"), r.get("fail"),
                     cpu, cpu / ok * 1e3 if cpu and ok else None, vm.get("disk read MB/s"), srv.get("block cache miss %"),
                     vm.get("psi io some %"), vm.get("VmRSS max GB"), srv.get("ingest lag s (Shards summed, mean)")])
        if r.get("req/s") and (best is None or r["req/s"] > best[1]):
            best = (u, r["req/s"])
    return rows, best


PERF = [
    ("vector: PQ/ADC scan", r"pq9sums|Lut4scan|list_distances|scan_share|EntryShape3key|offer_nearest|order_key"),
    ("vector: centroids, rerank dot", r"ivf3dot|Metric7prepare|nearest_lists|half.*convert_to_f32|rerank"),
    ("text: scoring (maxscore)", r"maxscore|score_texts|Cursor7advance|Cursor4load|bm25"),
    ("text: postings decode", r"decode_postings|decode_tiers|varint|codec.*Reader"),
    ("doc_key", r"doc_key|DocKey"),
    ("read path: kernel", r"rep_movs|filemap|xas_|entry_SYSCALL|syscall_return|vfs_read|__fdget|fsnotify|copy_page|ksys_pread|__x64_sys_pread|touch_atime|folio|page_cache|security_file|rw_verify|fput"),
    ("crc32c", r"crc32c|crc_u64"),
    ("block dir / caches", r"BlockDirectory|Lru|cache"),
    ("lz4", r"lz4|LZ4"),
    ("malloc/free", r"malloc|cfree|realloc|_int_free|_int_malloc|memmove|memcpy|libc"),
    ("sync/sched", r"futex|Mutex|Condvar|park|schedule|switch_to|pick_next|native_write_msr|perf_"),
]


def perf_shares(path):
    """Share of CPU by category from `perf report --sort dso,symbol` text."""
    tot, seen = defaultdict(float), 0.0
    for line in read(path).splitlines():
        m = re.match(r"\s+([\d.]+)%\s+(\S+)\s+\[[.k]\]\s+(\S+)", line)
        if not m:
            continue
        pct, dso, sym = float(m[1]), m[2], m[3]
        seen += pct
        name = next((n for n, pat in PERF if re.search(pat, sym) or (n == "malloc/free" and dso.startswith("libc"))), "other (listed)")
        tot[name] += pct
    tot["(below the 0.2% listing limit)"] = 100 - seen
    return tot


GROUPS = {"C": "Search under load: users against latency, throughput and CPU",
          "D": "Vector search at 100 users per nprobe (step name)",
          "E": "Deployment profiles", "F": "CPU scaling (cpu.cores + CPUQuota)",
          "H": "Ingest and search together", "J": "Under perf"}


def summary(root):
    steps = [Step(d) for d in sorted(root.iterdir()) if (d / "client").is_dir()]
    ident = root / "A-identity" / "identity.txt"
    if ident.exists():
        print("== Run identity (A-identity/identity.txt)")
        for line in read(ident).splitlines():
            if re.match(r"(new|base) [0-9a-f]{7,}|[0-9a-f]{40} |Model name|Linux ", line):
                print("  " + line)
    ingests = [s for s in steps if s.run]
    if ingests:
        print("\n== Ingest: docs/s (closed loop), time until searchable, recall@10, Segments once settled")
        ingest_table(ingests)
    by_group = defaultdict(list)
    for s in steps:
        if s.searches:
            g = s.name.split("-")[0]
            by_group[g if g in GROUPS else "other"].append(s)
    for g in sorted(by_group):
        print(f"\n== {GROUPS.get(g, 'Searches')}")
        rows, peaks = [], []
        for s in by_group[g]:
            r, best = search_rows(s)
            rows += r
            if best:
                peaks.append(f"{s.name} {best[1]:,.0f}/s at {best[0]} users")
        table(["step", "mode", "users", "req/s", "p50 ms", "p99 ms", "429", "fail", "cpu cores", "cpu ms/search",
               "disk MB/s", "blk miss %", "psi io %", "rss GB", "lag s"], rows)
        print("  peak throughput: " + "; ".join(peaks))
    for s in steps:
        for p in sorted(s.d.glob("*symbols.txt")):
            print(f"\n== Where the CPU goes: {s.name}/{p.name}")
            for k, v in sorted(perf_shares(p).items(), key=lambda kv: -kv[1]):
                print(f"  {k:32} {v:5.1f}%")


def detail(step, warm):
    for ph in step.phases:
        a, b = step.window(ph, warm if step.warm is None or len(sys.argv) > 2 else step.warm)
        print(f"\n=== {ph[0]}: {b - a} s")
        r = step.vm(a, b)
        if r:
            out, cpu, states = r
            for k, v in out.items():
                print(f"  {k:34} {v:8.2f}")
            print("  thoth CPU cores by thread class:  " + ", ".join(f"{k} {v:.2f}" for k, v in sorted(cpu.items(), key=lambda kv: -kv[1]) if v >= 0.05))
            busy = {k: n for k, n in states.items() if k[1] in "RD" and n >= 0.1}
            print("  threads running (R) / in I/O wait (D), mean: " + ", ".join(f"{k}:{st} {n:.1f}" for (k, st), n in sorted(busy.items(), key=lambda kv: -kv[1])))
        for k, v in {**step.server(a, b), **step.client(a, b)}.items():
            print(f"  {k:34} {v:8.2f}")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    root = Path(sys.argv[1])
    if (root / "client").is_dir():
        detail(Step(root), int(sys.argv[2]) if len(sys.argv) > 2 else 20)
    else:
        summary(root)
