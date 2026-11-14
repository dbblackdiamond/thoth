"""python3 -I fl.py RUN_DIR...: the soak's gate window: .75 n <= docs < end ticks split by whether the memtable pool fell
> 8 MB at this tick or the next (a flush landing / kept memtable released): per-tick medians of p50/p99 t/v/h,
get p99, fjall cores, and the share of ticks near a drop."""
import csv, os, statistics as st, sys
K = ["search_text_p50_s", "search_vector_p50_s", "search_hybrid_p50_s", "search_hybrid_p99_s", "get_p99_s", "cpu_fjall_cores"]
def num(r, k):
    try: return float(r[k])
    except (KeyError, ValueError, TypeError): return None
for d in sys.argv[1:]:
    rows = list(csv.DictReader(open(os.path.join(d, "soak.csv"))))
    n = max(float(r["docs_acked"]) for r in rows)
    mt = [num(r, "pool_memtable_bytes") or 0 for r in rows]
    near = set()
    for i in range(1, len(rows)):
        if mt[i - 1] - mt[i] > 8e6: near.update((i - 1, i))
    w = [i for i, r in enumerate(rows) if .75 * n <= float(r["docs_acked"]) < n]
    out = [os.path.basename(d.rstrip("/"))[:34]]
    for nm, ix in (("near drop", [i for i in w if i in near]), ("rest", [i for i in w if i not in near])):
        if not ix: out.append("%s 0: none" % nm); continue
        med = lambda k: st.median(v for v in (num(rows[i], k) for i in ix) if v is not None and (v > 0 or k == "cpu_fjall_cores"))
        out.append("%s %d: p50 t/v/h %.1f/%.1f/%.1f h99 %.1f get99 %.2f fjall %.3f" % (nm, len(ix), *(med(k) * 1e3 for k in K[:5]), st.mean(num(rows[i], K[5]) or 0 for i in ix)))
    print(" | ".join(out))
