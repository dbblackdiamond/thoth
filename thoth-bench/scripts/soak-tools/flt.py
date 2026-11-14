"""python3 -I flt.py BASE_DIRS(comma) BASE2_DIRS(comma) RUN_DIR: ds2.68 check, filtered-search p99 per tick
(search_filter_p99_s, .75 n <= docs < end of ingest, the soak's gate window): medians and Mann-Whitney z of RUN vs each pooled base."""
import csv, math, os, statistics as st, sys
def mw(a, b):
    allv = sorted([(v, 0) for v in a] + [(v, 1) for v in b]); rk, i = {}, 0
    while i < len(allv):
        j = i
        while j < len(allv) and allv[j][0] == allv[i][0]: j += 1
        for x in range(i, j): rk[x] = (i + j + 1) / 2
        i = j
    rb = sum(rk[x] for x, (v, g) in enumerate(allv) if g == 1); n1, n2 = len(a), len(b)
    return (rb - n2 * (n2 + 1) / 2 - n1 * n2 / 2) / math.sqrt(n1 * n2 * (n1 + n2 + 1) / 12)
def w(d):
    rows = list(csv.DictReader(open(os.path.join(d, "soak.csv")))); n = max(float(r["docs_acked"]) for r in rows)
    v = [float(r["search_filter_p99_s"]) for r in rows if .75 * n <= float(r["docs_acked"]) < n and float(r["search_filter_p99_s"] or 0) > 0]
    print("%-40s filter p99 per-tick med %.1f p90 %.1f max %.1f ms, n %d" % (os.path.basename(d.rstrip("/")), 1e3 * st.median(v), 1e3 * sorted(v)[int(.9 * len(v))], 1e3 * max(v), len(v)))
    return v
B1 = [x for d in sys.argv[1].split(",") for x in w(d)]
B2 = [x for d in sys.argv[2].split(",") for x in w(d)]
R = w(sys.argv[3])
for nm, B in (("base1", B1), ("base2", B2)): print("run vs pooled %s: %+.1f%% z %+.2f" % (nm, 100 * (st.median(R) / st.median(B) - 1), mw(B, R)))
print("base1 vs base2: %+.1f%% z %+.2f" % (100 * (st.median(B1) / st.median(B2) - 1), mw(B2, B1)))
