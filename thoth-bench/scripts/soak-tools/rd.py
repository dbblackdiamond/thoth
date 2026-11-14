"""python3 -I rd.py RUN_DIR...: per 5M-doc band, per-tick median get p99 and hybrid p50/p99, gets/s,
docs/s; and DATA's disk (hm.disk) r_await/w_await/r/s/w/s/wMB/s medians (5 s iostat) in the same band."""
import csv, datetime as dt, math, os, re, statistics as st, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.argv, _a = sys.argv[:1], sys.argv; from hm import op, iostat, disk, utc, ANSI; sys.argv = _a
for d in sys.argv[1:]:
    log = ANSI.sub("", op(os.path.join(d, "soak.log")).read())
    t0 = utc(re.search(r"^(\S+) .*bench started", log, re.M).group(1))
    rows = list(csv.DictReader(op(os.path.join(d, "soak.csv"))))
    io_ = iostat(op(os.path.join(d, "iostat.log")), disk(d))
    n = max(float(r["docs_acked"]) for r in rows)
    print("==", os.path.basename(d))
    for lo in range(0, math.ceil(n / 1e6), 5):
        b = [r for r in rows if lo * 1e6 <= float(r["docs_acked"]) < (lo + 5) * 1e6 and float(r["docs_acked"]) < n]
        if len(b) < 3: continue
        e0, e1 = float(b[0]["elapsed_s"]), float(b[-1]["elapsed_s"])
        m = lambda k: st.median([float(r[k]) for r in b if r[k] and float(r[k]) > 0])
        iv = [v for t, v in io_ if t0 + e0 <= t <= t0 + e1]
        im = lambda k: st.median([v[k] for v in iv])
        print("  %2d-%2dM %4.0f s docs/s %5.0f gets/s %5.0f | get p99 %.2f ms  h p50 %.1f p99 %.1f | r/s %5.0f r_await %.2f w/s %4.0f wMB/s %4.0f w_await %.2f util %.0f" % (lo, lo + 5, e1 - e0,
            (float(b[-1]["docs_acked"]) - float(b[0]["docs_acked"])) / (e1 - e0), (float(b[-1]["gets"]) - float(b[0]["gets"])) / (e1 - e0),
            m("get_p99_s") * 1e3, m("search_hybrid_p50_s") * 1e3, m("search_hybrid_p99_s") * 1e3, im("r/s"), im("r_await"), im("w/s"), im("wMB/s"), im("w_await"), im("%util")))
