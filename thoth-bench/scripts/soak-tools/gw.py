"""python3 -I gw.py RUN_DIR...: g9mq G1, the soak's own gate window (last quarter of the docs, ingest only) split by
phase: all; excluding ticks overlapping [tier-3 publish, +60 s]; inside the tier-3 merge (before publish); outside
both. Per split: ticks, per-tick med p50/p99 t/v/h, % h>250/h>300, ticks any p99>500, and the pooled hybrid p99
lower bound (k-th largest tick p99, as post.py / cal.py), next to the soak's gate p99."""
import csv, math, os, re, statistics as st, sys, datetime
A = re.compile(r"\x1b\[[0-9;]*m")
ts = lambda s: datetime.datetime.fromisoformat(s[:26])
P = ("search_text_p50_s", "search_vector_p50_s", "search_hybrid_p50_s", "search_text_p99_s", "search_vector_p99_s", "search_hybrid_p99_s")
for d in sys.argv[1:]:
    log = A.sub("", open(os.path.join(d, "soak.log"), errors="replace").read())
    t0 = ts(re.search(r"^(\S+) .*bench started", log, re.M).group(1))
    m3 = [((ts(m.group(1)) - t0).total_seconds() - float(m.group(2)), (ts(m.group(1)) - t0).total_seconds())
          for m in re.finditer(r"^(\S+) .*merged Segments .*tier=3.* seconds=([\d.]+)", log, re.M)]
    rows = list(csv.DictReader(open(os.path.join(d, "soak.csv"))))
    n = max(float(r["docs_acked"]) for r in rows)
    ticks = [(float(q["elapsed_s"]), float(r["elapsed_s"]), q, r) for q, r in zip(rows, rows[1:])
             if .75 * n <= float(r["docs_acked"]) < n and float(r["search_hybrid_p99_s"] or 0) > 0]
    post = lambda a, b: any(b >= p and a <= p + 60 for _, p in m3)
    inm = lambda a, b: any(s <= b and a < p for s, p in m3)
    g = re.search(r"^soak gate: search hybrid p99 ([\d.]+) s", log, re.M)
    print("== %s: gate window %.2fM-%.0fM, soak gate hybrid p99 %.1f ms; tier-3 merges %s" % (os.path.basename(d.rstrip("/")), .75 * n / 1e6, n / 1e6, 1e3 * float(g.group(1)), ["%.0f-%.0f s" % x for x in m3]))
    for nm, sel in (("all", lambda a, b: True), ("excl post60", lambda a, b: not post(a, b)), ("post60", post),
                    ("in tier-3 merge", lambda a, b: inm(a, b) and not post(a, b)), ("outside both", lambda a, b: not inm(a, b) and not post(a, b))):
        t = [x for x in ticks if sel(x[0], x[1])]
        if not t: print("   %-16s ticks 0" % nm); continue
        h = sorted(float(r[P[5]]) for _, _, _, r in t)
        hs = int(sum(float(r["searches"]) - float(q["searches"]) for _, _, q, r in t) / 4)
        k = max(1, hs - math.ceil(.99 * hs) + 1)
        md = lambda c: 1e3 * st.median(float(r[c]) for _, _, _, r in t if float(r[c] or 0) > 0)
        big = sum(max(float(r[c] or 0) for c in P[3:]) > .5 for _, _, _, r in t)
        print("   %-16s ticks %4d p50 t/v/h %.1f/%.1f/%.1f p99 t/v/h %.1f/%.1f/%.1f | h>250 %.1f%% h>300 %.1f%% any>500 %d | ~%d hybrid, bound >= %.0f (k=%d) ms" % (
            nm, len(t), *(md(c) for c in P), 100 * sum(x > .25 for x in h) / len(h), 100 * sum(x > .3 for x in h) / len(h), big, hs, 1e3 * h[-k] if k <= len(h) else float("nan"), k))
