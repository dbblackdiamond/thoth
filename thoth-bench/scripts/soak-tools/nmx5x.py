"""python3 -I nmx5x.py BASE_DIRS(comma) RUN_DIRS(comma) ALL_DIRS...: exclusion cache (cache_query) misses/s and
hit ratio per-tick median over the gate window (.75 n <= docs < end) per dir; then pooled RUN vs pooled BASE per-tick Mann-Whitney z (as a20.py)."""
import csv, math, os, statistics as st, sys
K = ["search_text_p50_s", "search_vector_p50_s", "search_hybrid_p50_s", "search_text_p99_s", "search_vector_p99_s",
     "search_hybrid_p99_s", "get_p99_s", "cpu_searcher_cores", "cache_query_misses_per_s"]
def win(d):
    rows = list(csv.DictReader(open(os.path.join(d, "soak.csv"))))
    n = max(float(r["docs_acked"]) for r in rows)
    return [r for r in rows if .75 * n <= float(r["docs_acked"]) < n]
def vals(rs, k, pos=True):
    out = []
    for r in rs:
        try: v = float(r[k])
        except (KeyError, ValueError, TypeError): continue
        if v > 0 or not pos: out.append(v)
    return out
def mw(a, b):
    allv = sorted([(v, 0) for v in a] + [(v, 1) for v in b]); rk, i = {}, 0
    while i < len(allv):
        j = i
        while j < len(allv) and allv[j][0] == allv[i][0]: j += 1
        for x in range(i, j): rk[x] = (i + j + 1) / 2
        i = j
    rb = sum(rk[x] for x, (v, g) in enumerate(allv) if g == 1); n1, n2 = len(a), len(b)
    return (rb - n2 * (n2 + 1) / 2 - n1 * n2 / 2) / math.sqrt(n1 * n2 * (n1 + n2 + 1) / 12)
for d in sys.argv[3:]:
    w = win(d)
    print("%-36s cache_query misses/s med %.1f mean %.1f hit %.3f | v>250 %.1f%% h>250 %.1f%%" % (os.path.basename(d.rstrip("/")),
        st.median(vals(w, "cache_query_misses_per_s", False)), st.mean(vals(w, "cache_query_misses_per_s", False)),
        st.median(vals(w, "cache_query_hit_ratio", False)),
        100 * sum(v > .25 for v in vals(w, "search_vector_p99_s")) / len(w), 100 * sum(v > .25 for v in vals(w, "search_hybrid_p99_s")) / len(w)))
B = [r for d in sys.argv[1].split(",") for r in win(d)]
R = [r for d in sys.argv[2].split(",") for r in win(d)]
print("pooled %s vs base %s" % (sys.argv[2], sys.argv[1]))
for k in K:
    a, b = vals(B, k, k.startswith("cache") is False), vals(R, k, k.startswith("cache") is False)
    print("   %-26s base %.4g run %.4g (%+.1f%%) z %+.2f" % (k, st.median(a), st.median(b), 100 * (st.median(b) / st.median(a) - 1), mw(a, b)))
