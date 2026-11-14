"""python3 -I tail.py RUN_DIR...: gate-window hybrid p99 > 250/300 ticks: share within +-2 ticks of a memtable pool
drop > 8 MB (vs the share of all window ticks that are), and share inside the tier-3 merge (from soak.log)."""
import csv, datetime, os, re, sys
for d in sys.argv[1:]:
    rows = list(csv.DictReader(open(os.path.join(d, "soak.csv"))))
    n = max(float(r["docs_acked"]) for r in rows)
    mt = [float(r["pool_memtable_bytes"] or 0) for r in rows]
    drop = [i for i in range(1, len(rows)) if mt[i - 1] - mt[i] > 8e6]
    near = {j for i in drop for j in range(i - 2, i + 3)}
    log = re.sub(r"\x1b\[[0-9;]*m", "", open(os.path.join(d, "soak.log"), errors="replace").read())
    ts = lambda s: datetime.datetime.fromisoformat(s[:26])
    t0 = ts(re.search(r"^(\S+) .*bench started", log, re.M).group(1))
    m = [((ts(x.group(1)) - t0).total_seconds() - float(x.group(2)), (ts(x.group(1)) - t0).total_seconds())
         for x in re.finditer(r"^(\S+) .*merged Segments .*tier=3.* seconds=([\d.]+)", log, re.M)]
    inm = lambda r: any(a <= float(r["elapsed_s"]) <= b for a, b in m)
    w = [i for i, r in enumerate(rows) if .75 * n <= float(r["docs_acked"]) < n]
    h = lambda i: float(rows[i]["search_hybrid_p99_s"] or 0)
    out = "%-22s window %d: near-drop %.0f%% in-tier3 %.0f%%" % (os.path.basename(d.rstrip("/"))[19:], len(w), 100 * sum(i in near for i in w) / len(w), 100 * sum(inm(rows[i]) for i in w) / len(w))
    for t in (.25, .3):
        x = [i for i in w if h(i) > t]
        out += " | h>%d n %d near-drop %.0f%% in-tier3 %.0f%% (rate in/out tier3 %.1f/%.1f%%)" % (t * 1e3, len(x), 100 * sum(i in near for i in x) / len(x), 100 * sum(inm(rows[i]) for i in x) / len(x),
            100 * sum(inm(rows[i]) for i in x) / max(1, sum(inm(rows[i]) for i in w)), 100 * sum(not inm(rows[i]) for i in x) / max(1, sum(not inm(rows[i]) for i in w)))
    print(out)
