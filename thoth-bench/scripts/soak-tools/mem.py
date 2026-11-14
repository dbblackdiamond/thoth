"""python3 -I mem.py RUN_DIR...: memory after 8l6b/ksji. Per run: the soak's pool gate lines for memtable,
op_cache, index_build and engine resident; op_cache and memtable pool peak / budget and medians over ingest
and the gate window (.75 n <= docs < end); heap beyond pools (heap_in_use - harness - pools - tick-0 heap, as a20.py)."""
import csv, os, re, statistics as st, sys
def f(r, k):
    try: return float(r[k])
    except (KeyError, ValueError, TypeError): return None
for d in sys.argv[1:]:
    rows = list(csv.DictReader(open(os.path.join(d, "soak.csv"))))
    n = max(float(r["docs_acked"]) for r in rows)
    ing = [r for r in rows[1:] if float(r["docs_acked"]) < n]
    w = [r for r in ing if float(r["docs_acked"]) >= .75 * n]
    log = re.sub(r"\x1b\[[0-9;]*m", "", open(os.path.join(d, "soak.log"), errors="replace").read())
    print("== " + os.path.basename(d.rstrip("/")))
    for g in re.findall(r"^soak gate: ((?:pool (?:memtable|op_cache|index_build) peak|engine resident peak).*)$", log, re.M): print("   gate: " + g)
    for p in ("op_cache", "memtable"):
        v = [f(r, "pool_%s_bytes" % p) or 0 for r in rows]
        b = f(rows[-1], "pool_%s_budget_bytes" % p)
        i = max(range(len(v)), key=v.__getitem__)
        print("   %-8s pool peak %.1f MB at %.2fM docs (elapsed %.0f s, lingering %s) / budget %.1f MB (%.0f%%); ingest median %.1f, %gM-end median %.1f MB, ticks at > 90%% budget %d" % (
            p, v[i] / 1e6, float(rows[i]["docs_acked"]) / 1e6, float(rows[i]["elapsed_s"]), rows[i].get("lingering", "-"), b / 1e6, 100 * v[i] / b,
            st.median(f(r, "pool_%s_bytes" % p) or 0 for r in ing) / 1e6, .75 * n / 1e6, st.median(f(r, "pool_%s_bytes" % p) or 0 for r in w) / 1e6, sum(x > .9 * b for x in v)))
    pk = [k for k in rows[0] if k.startswith("pool_") and k.endswith("_bytes") and not k.endswith("_budget_bytes")]
    base = next((f(r, "heap_in_use_bytes") for r in rows if r["tick"] == "0"), None) or 0
    hb = [((f(r, "heap_in_use_bytes") or 0) - (f(r, "harness_bytes") or 0) - sum(f(r, k) or 0 for k in pk) - base, r) for r in rows[1:] if f(r, "heap_in_use_bytes")]
    raw = [h + base for h, r in hb]
    mx = max(hb, key=lambda x: x[0])
    hw = [h for h, r in hb if .75 * n <= float(r["docs_acked"]) < n]
    print("   heap beyond pools (tick-0 %.0f MB subtracted): run max %.0f MB at %.2fM docs (lingering %s), %gM-end median %.0f max %.0f MB; raw (no baseline) median %.0f max %.0f MB" % (
        base / 1e6, mx[0] / 1e6, float(mx[1]["docs_acked"]) / 1e6, mx[1].get("lingering", "-"), .75 * n / 1e6, st.median(hw) / 1e6, max(hw) / 1e6, st.median(raw) / 1e6, max(raw) / 1e6))
    er = [f(r, "engine_resident_bytes") or 0 for r in rows]
    print("   engine_resident max %.0f MB, unaccounted max %.0f MB" % (max(er) / 1e6, max(f(r, "unaccounted_bytes") or 0 for r in rows) / 1e6))
