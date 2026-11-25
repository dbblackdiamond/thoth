"""python3 -I t3docs.py RUN_DIR...: per run (soak.log, soak.csv), the end of ingest (s), the ingest
rate over its last 400 s (docs/s), and the last 4 merges of tier 2 and up from the `merged Segments`
log lines: `t<tier> <start>-<end>s <docs at start>M-<docs at end>M`, seconds from `bench started`
and documents acknowledged then."""
import csv, re, sys, datetime, bisect
A = re.compile(r"\x1b\[[0-9;]*m")
ts = lambda s: datetime.datetime.fromisoformat(s[:26])
for d in sys.argv[1:]:
    log = A.sub("", open(d + "/soak.log", errors="replace").read())
    t0 = ts(re.search(r"^(\S+) .*bench started", log, re.M).group(1))
    rows = list(csv.DictReader(open(d + "/soak.csv")))
    E = [float(r["elapsed_s"]) for r in rows]; D = [float(r["docs_acked"]) for r in rows]
    n = max(D); end = next(e for e, x in zip(E, D) if x >= n)
    def docs(t):
        i = bisect.bisect_left(E, t); return D[min(i, len(D) - 1)]
    out = []
    for m in re.finditer(r"^(\S+) .*merged Segments .*tier=(\d+).*doc_keys=(\d+).* seconds=([\d.]+)", log, re.M):
        if int(m.group(2)) < 2: continue
        e = (ts(m.group(1)) - t0).total_seconds(); b = e - float(m.group(4))
        out.append("t%s %.0f-%.0fs %.2fM-%.2fM" % (m.group(2), b, e, docs(b) / 1e6, docs(e) / 1e6))
    # rate in last 400s of ingest
    i0 = bisect.bisect_left(E, end - 400)
    print(d.split("/")[-1], "end %.0f" % end, "rate last400 %.0f" % ((n - D[i0]) / (end - E[i0])))
    print("  ", "; ".join(out[-4:]))
