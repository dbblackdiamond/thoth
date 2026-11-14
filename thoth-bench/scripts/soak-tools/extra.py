"""Usage: python3 -I extra.py RUN_DIR...: per run, share of gate-window ticks (.75 n <= docs < end, as the soak) whose
per-tick vector/hybrid/text p99 exceeds 200/250 ms, by 1M-doc band too, and the gate profile's searches."""
import csv, os, sys
for d in sys.argv[1:]:
    rows = list(csv.DictReader(open(os.path.join(d, "soak.csv"))))
    n = max(float(r["docs_acked"]) for r in rows)
    w = [r for r in rows if .75 * n <= float(r["docs_acked"]) < n]
    def share(rs, k, t):
        v = [float(r[k]) for r in rs if r.get(k) not in (None, "") and float(r[k]) > 0]
        return 100.0 * sum(x > t for x in v) / len(v) if v else float("nan")
    print("== %s ticks %d" % (os.path.basename(d.rstrip("/")), len(w)))
    for m in ("vector", "hybrid", "text"):
        k = "search_%s_p99_s" % m
        print("   %-6s >250 %.1f%%  >200 %.1f%%" % (m, share(w, k, .25), share(w, k, .2)))
    bands = []
    for lo in range(int(.75 * n / 1e6) - 2, int(n / 1e6)):
        b = [r for r in rows if lo * 1e6 <= float(r["docs_acked"]) < min((lo + 1) * 1e6, n)]
        bands.append("%dM %.0f/%.0f" % (lo, share(b, "search_vector_p99_s", .25), share(b, "search_hybrid_p99_s", .25)))
    print("   v/h >250 %% by band: " + "  ".join(bands))
    gp = os.path.join(d, "gate-profile.log")
    if os.path.exists(gp):
        ticks = [l.split(",")[0] for l in open(gp) if " " not in l.strip()]
        by = {r["tick"]: r for r in rows}
        if len(ticks) == 2 and all(t in by for t in ticks):
            print("   gate profile ticks %s-%s docs %s-%s searches %d, per 30 s %.0f" % (ticks[0], ticks[1], by[ticks[0]]["docs_acked"], by[ticks[1]]["docs_acked"], int(by[ticks[1]]["searches"]) - int(by[ticks[0]]["searches"]),
                (int(by[ticks[1]]["searches"]) - int(by[ticks[0]]["searches"])) * 30 / (float(by[ticks[1]]["elapsed_s"]) - float(by[ticks[0]]["elapsed_s"]))))
