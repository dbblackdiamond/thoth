"""python3 -I loads.py PERF_TXT_GZ...: search-thread samples inside Shared::load_run, split by the
search kind on the stack (vector scan_share / exact / rerank / text), and how many distinct threads
are inside load_run in the same 20 ms bin (redundant concurrent loads)."""
import gzip, re, sys
from collections import Counter, defaultdict
hdr = re.compile(r"^(\S.*?)\s+(\d+)\s+([\d.]+):")
for path in sys.argv[1:]:
    kind = Counter(); bins = defaultdict(set); tot = n = 0; comm = tid = t = None; st = []
    def done():
        global tot, n
        if not comm or not comm.startswith(("soak-searcher", "thoth-rerank")): return
        tot += 1
        if not any("load_run" in x for x in st): return
        n += 1
        k = "scan_share/offer_nearest" if any("scan_share" in x for x in st) else "rerank" if any("search::rerank" in x for x in st) \
            else "text" if any("Searcher>::text" in x for x in st) else "vector exact" if any("exact_" in x for x in st) else "other"
        kind[k] += 1; bins[int(t / 0.02)].add(tid)
    with gzip.open(path, "rt", errors="replace") as f:
        for line in f:
            if not line.strip():
                done(); comm = None; st = []
            elif not line[0].isspace():
                m = hdr.match(line); comm, tid, t = m.group(1), m.group(2), float(m.group(3))
            else:
                st.append(line)
    c = Counter(len(v) for v in bins.values())
    print("== %s: load_run %d of %d search samples (%.1f%%); by kind %s" % (path, n, tot, 100 * n / max(tot, 1), dict(kind)))
    print("   20 ms bins with load_run samples, by distinct threads: %s; samples in bins with >=2 threads %.0f%%" % (
        dict(sorted(c.items())), 100 * sum(len(v) for v in bins.values() if len(v) >= 2) / max(sum(len(v) for v in bins.values()), 1)))
