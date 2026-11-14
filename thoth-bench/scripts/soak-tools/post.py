"""python3 -I post.py RUN_DIR...: ja6o P1, the ticks around each tier-3 publish. Windows (tick = the
interval since the previous row, as hm.py): gate (.75 n <= docs < end of ingest, the soak's), linger-pre (lingering
ticks before the first tier-3 publish), post60 (ticks overlapping [publish, publish + 60 s], lingering
or not: hm.py's post-tier-3 60 s), linger-after (lingering ticks past publish + 60 s). Per window:
per-tick p50/p99 medians t/v/h, hybrid p99 p90/max, % h>250/h>300, ticks any p99>500, a bound on the
pooled hybrid p99 (per-tick p99 of ~10 searches is the tick's max, so the k-th largest tick max is a
lower bound for the pooled p99's rank k; the max an upper bound), cold-read columns, 1 s iostat of DATA's disk (hm.disk)
and sys1 PSI/vmstat. Then post60 tick by tick."""
import bisect, csv, math, os, re, statistics as st, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.argv, _a = sys.argv[:1], sys.argv; from hm import op, iostat, disk, utc, ANSI, f, pct; sys.argv = _a
P99 = ("search_text_p99_s", "search_vector_p99_s", "search_hybrid_p99_s")
P50 = ("search_text_p50_s", "search_vector_p50_s", "search_hybrid_p50_s")
COLD = ("cache_block_cache_misses_per_s", "cache_block_dir_cache_misses_per_s", "cache_ann_cache_misses_per_s",
        "cache_lexicon_cache_misses_per_s", "fs_read_searcher_bytes_per_s", "fs_read_bytes_per_search", "disk_read_bytes_per_s",
        "fs_pack_opens_per_s", "get_p99_s", "cpu_searcher_cores", "cpu_total_cores", "pool_index_build_bytes")
def med(ts, k):
    v = [x for x in (f(r, k) for _, _, r in ts) if x is not None]
    return st.median(v) if v else float("nan")
def report(d):
    name = os.path.basename(d.rstrip("/"))
    log = ANSI.sub("", op(os.path.join(d, "soak.log")).read())
    t0 = utc(re.search(r"^(\S+) .*bench started", log, re.M).group(1))
    rows = list(csv.DictReader(op(os.path.join(d, "soak.csv"))))
    n = max(float(r["docs_acked"]) for r in rows)
    ticks, prev = [], 0.0
    for q, r in zip(rows, rows[1:]):
        e = float(r["elapsed_s"]); r["_prev_searches"] = q["searches"]; ticks.append((prev, e, r)); prev = e
    searching = [t for t in ticks if (f(t[2], "search_hybrid_p99_s") or 0) > 0]
    end_ingest = next(e for a, e, r in ticks if float(r["docs_acked"]) >= n)
    t3 = [utc(m.group(1)) - t0 for m in re.finditer(r"^(\S+) .*merged Segments .*tier=(\d+).*doc_keys=(\d+)", log, re.M) if int(m.group(2)) >= 3]
    t3m = [(utc(m.group(1)) - t0, int(m.group(2)), int(m.group(3)) / 1e6, float(m.group(4))) for m in re.finditer(r"^(\S+) .*merged Segments .*tier=(\d+).*doc_keys=(\d+).* seconds=([\d.]+)", log, re.M) if int(m.group(2)) >= 2]
    ling = [t for t in ticks if t[2].get("lingering") == "1"]
    print("== %s: ingest ends %.0f s (first tick at %d docs); tier>=2 merges published at %s" % (name, end_ingest, n, ", ".join("%.0f s (tier %d, %.1fM keys, %.0f s, began %.0f)" % (e, tr, k, s, e - s) for e, tr, k, s in t3m)))
    if ling:
        print("   linger ticks %d, elapsed %.1f-%.1f s (%.0f s), last tick pool_index_build %s B, docs %s" % (len(ling), ling[0][0], ling[-1][1], ling[-1][1] - ling[0][0], ling[-1][2]["pool_index_build_bytes"], ling[-1][2]["docs_acked"]))
    # Not the row after the final pass (its tick spans minutes and holds no closed-loop searches).
    post = lambda t: t[1] - t[0] < 5 and any(t[1] >= p and t[0] <= p + 60 for p in t3)
    first = min(t3) if t3 else math.inf
    wins = [("gate %gM-end" % (.75 * n / 1e6), [t for t in searching if .75 * n <= float(t[2]["docs_acked"]) < n]),
            ("ingest excl post60", [t for t in searching if .75 * n <= float(t[2]["docs_acked"]) < n and not post(t)]),
            ("linger-pre", [t for t in ling if t[1] < first]),
            ("post60", [t for t in searching if post(t)]),
            ("linger-after", [t for t in ling if t3 and t[0] > max(t3) + 60]),
            ("linger all", [t for t in ling if t in searching])]
    io1 = iostat(op(os.path.join(d, "iostat1.log")), disk(d)) if op(os.path.join(d, "iostat1.log")) else []
    io_t = [t for t, v in io1]
    sr = [r for r in csv.DictReader(op(os.path.join(d, "sys1.csv")))] if op(os.path.join(d, "sys1.csv")) else []
    sr = [r for r in sr if f(r, "epoch") and f(r, "psi_io_some_us") is not None]
    for nm, ts in wins:
        if not ts: print("   %-18s ticks 0" % nm); continue
        h = sorted(f(r, P99[2]) for a, b, r in ts)
        hs = int(sum(float(r["searches"]) - float(r["_prev_searches"]) for a, b, r in ts) / 4)
        k = max(1, hs - math.ceil(.99 * hs) + 1)  # values >= the pooled p99 (rank ceil(.99 N))
        lb = h[-k] if k <= len(h) else h[0]
        big = sum(max(f(r, x) or 0 for x in P99) > .5 for a, b, r in ts)
        print("   %-18s ticks %3d (%.0f-%.0f s) p50 t/v/h %.1f/%.1f/%.1f p99 t/v/h %.1f/%.1f/%.1f | h p99 p90 %.0f max %.0f | h>250 %.1f%% h>300 %.1f%% any>500 %d | ~%d hybrid searches, pooled h p99 >= %.0f (k=%d) <= %.0f ms" % (
            nm, len(ts), ts[0][0], ts[-1][1], *(1e3 * med(ts, x) for x in P50 + P99), 1e3 * pct(h, .9), 1e3 * h[-1],
            100 * sum(x > .25 for x in h) / len(h), 100 * sum(x > .3 for x in h) / len(h), big, hs, 1e3 * lb, k, 1e3 * h[-1]))
        print("      cold med: blk miss/s %.0f blkdir miss/s %.0f ann miss/s %.0f lex miss/s %.0f | searcher read %.1f MB/s, %.1f MB/search, disk read %.1f MB/s, pack opens/s %.0f | get p99 %.2f ms | cores searcher %.2f total %.2f | idx-build pool med %.0f MB" % (
            *(med(ts, x) for x in COLD[:4]), med(ts, COLD[4]) / 1e6, med(ts, COLD[5]) / 1e6, med(ts, COLD[6]) / 1e6, med(ts, COLD[7]), 1e3 * med(ts, COLD[8]), med(ts, COLD[9]), med(ts, COLD[10]), med(ts, COLD[11]) / 1e6))
        a, b = t0 + ts[0][0], t0 + ts[-1][1]
        iv = [v for t, v in io1 if a <= t <= b + 1]
        if iv:
            m = lambda x: st.median(v[x] for v in iv)
            print("      iostat1 %s n %d: r/s med %.0f max %.0f, rMB/s med %.1f max %.1f, r_await med %.2f p90 %.2f max %.1f ms, w/s med %.0f, wMB/s med %.1f, w_await med %.2f max %.1f, aqu max %.1f, util med %.0f%% max %.0f%%" % (
                disk(d), len(iv), m("r/s"), max(v["r/s"] for v in iv), m("rMB/s"), max(v["rMB/s"] for v in iv), m("r_await"), pct([v["r_await"] for v in iv], .9), max(v["r_await"] for v in iv),
                m("w/s"), m("wMB/s"), m("w_await"), max(v["w_await"] for v in iv), max(v["aqu-sz"] for v in iv), m("%util"), max(v["%util"] for v in iv)))
        ss = [r for r in sr if a - 1 <= f(r, "epoch") <= b + 1]
        if len(ss) > 2:
            dt_ = f(ss[-1], "epoch") - f(ss[0], "epoch")
            d_ = lambda x: (f(ss[-1], x) - f(ss[0], x)) / dt_
            print("      sys1 n %d: PSI io some/full %.1f/%.1f%%, mem some/full %.1f/%.1f%% | /s pgmajfault %.0f refault %.0f pgscan_kswapd %.0f allocstall %.1f | Dirty max %.0f MB, MemFree min %.0f MB" % (
                len(ss), d_("psi_io_some_us") / 1e4, d_("psi_io_full_us") / 1e4, d_("psi_mem_some_us") / 1e4, d_("psi_mem_full_us") / 1e4,
                d_("pgmajfault"), d_("workingset_refault_file"), d_("pgscan_kswapd"), d_("allocstall"), max(f(r, "dirty_kb") for r in ss) / 1e3, min(f(r, "memfree_kb") for r in ss) / 1e3))
    for p in t3:
        print("   post60 of publish at %.0f s, tick by tick (s after publish: p50 t/v/h | p99 t/v/h ms | blk miss/s | searcher MB/s | linger):" % p)
        for a, b, r in [t for t in searching if post(t) and t[1] >= p and t[0] <= p + 60]:
            print("     %+6.1f  %5.1f %5.1f %5.1f | %6.1f %6.1f %6.1f | %6.0f | %6.1f | %s %s" % (b - p, *(1e3 * (f(r, x) or 0) for x in P50 + P99), f(r, COLD[0]) or 0, (f(r, COLD[4]) or 0) / 1e6, r.get("lingering", "-"), "<ingest" if float(r["docs_acked"]) < n else ""))
for d in sys.argv[1:]: report(d)
