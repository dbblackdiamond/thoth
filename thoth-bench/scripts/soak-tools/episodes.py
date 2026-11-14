"""python3 -I episodes.py PERF_TXT_GZ...: per search thread, runs of consecutive samples inside
Shared::load_run (gap <= 6 ms): episode count and duration percentiles (ms on CPU)."""
import gzip, re, sys
from collections import defaultdict
hdr = re.compile(r"^(\S.*?)\s+(\d+)\s+([\d.]+):")
for path in sys.argv[1:]:
    ev = defaultdict(list); comm = tid = t = None; inl = False
    def done():
        if comm and comm.startswith(("soak-searcher", "thoth-rerank")): ev[tid].append((t, inl))
    with gzip.open(path, "rt", errors="replace") as f:
        for line in f:
            if not line.strip():
                done(); comm = None; inl = False
            elif not line[0].isspace():
                m = hdr.match(line); comm, tid, t = m.group(1), m.group(2), float(m.group(3))
            elif "load_run" in line:
                inl = True
    eps = []
    for tid, xs in ev.items():
        xs.sort(); start = last = None; n = 0
        for t, i in xs:
            if i and last is not None and t - last <= 0.006:
                last = t; n += 1; continue
            if start is not None: eps.append((n, last - start))
            start = last = t if i else None; n = 1 if i else 0
        if start is not None: eps.append((n, last - start))
    d = sorted(n * 2.004 for n, _ in eps)
    q = lambda p: d[min(len(d) - 1, int(p * len(d)))]
    print("== %s: %d episodes, on-CPU ms p50 %.0f p90 %.0f p99 %.0f max %.0f; episodes >= 20 ms: %d, >= 50 ms: %d" % (
        path, len(d), q(.5), q(.9), q(.99), d[-1], sum(x >= 20 for x in d), sum(x >= 50 for x in d)))
