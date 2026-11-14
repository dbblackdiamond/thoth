"""python3 -I cal.py RUN_DIR [FROM_DOCS]: calibration of post.py's pooled hybrid p99 lower bound on a window whose
real pooled p99 the soak reports: ticks FROM <= docs < end of ingest (default: the soak's own gate window, the last
quarter of the docs). Prints the bound (k-th largest per-tick hybrid p99, k = searches at or over rank ceil(.99 N),
hybrid searches = searches / 4 as post.py) next to the soak gate line."""
import csv, math, os, re, sys
d = sys.argv[1]
rows = list(csv.DictReader(open(os.path.join(d, "soak.csv"))))
n = max(float(r["docs_acked"]) for r in rows)
lo = float(sys.argv[2]) if len(sys.argv) > 2 else .75 * n
ts = [(q, r) for q, r in zip(rows, rows[1:]) if lo <= float(r["docs_acked"]) < n and float(r["search_hybrid_p99_s"] or 0) > 0]
h = sorted(float(r["search_hybrid_p99_s"]) for q, r in ts)
hs = int(sum(float(r["searches"]) - float(q["searches"]) for q, r in ts) / 4)
k = max(1, hs - math.ceil(.99 * hs) + 1)
log = re.sub(r"\x1b\[[0-9;]*m", "", open(os.path.join(d, "soak.log"), errors="replace").read())
g = re.search(r"^soak gate: search hybrid p99 (.*)$", log, re.M)
print("%s from %.2fM: ticks %d, ~%d hybrid searches, k %d, bound %.1f ms | %s" % (os.path.basename(d.rstrip("/")), lo / 1e6, len(h), hs, k, 1e3 * h[-k], g.group(1) if g else "-"))
