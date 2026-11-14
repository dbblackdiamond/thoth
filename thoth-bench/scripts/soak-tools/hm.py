"""python3 -I hm.py RUN_DIR...: hmyj write-burst report over the soak's gate window (.75 n <= docs < end).
Ticks: share hybrid p99 > 250/300 ms, any t/v/h p99 > 500 ms. Write bursts = DATA's disk (disk()) intervals with
w_await > 10 ms, from iostat.log (5 s, every run) and iostat1.log(.gz) (1 s, hmyj runs): interval
share, P(hybrid p99 > 300) for ticks overlapping a burst vs the rest, >500 ticks inside bursts, bursts
within +-3 s of a merge end. sys1.csv(.gz): peak Dirty/Writeback, PSI %, allocstall/pgscan_direct in
burst vs rest seconds and in >500 ticks. Merges by tier: count, median s, keys/s."""
import csv, datetime as dt, gzip, io, math, os, re, statistics as st, sys
ANSI = re.compile(r"\x1b\[[0-9;]*m")
def op(p):
    for q in (p, p + ".gz"):
        if os.path.exists(q): return io.TextIOWrapper(gzip.open(q), errors="replace") if q.endswith(".gz") else open(q, errors="replace")
def f(r, k):
    try: return float(r[k])
    except (KeyError, ValueError, TypeError): return None
def utc(s): return dt.datetime.fromisoformat(s[:26]).replace(tzinfo=dt.timezone.utc).timestamp()
def disk(d):  # baseline.sh records the disk under DATA; older plexsrv runs: its LVM volume dm-0
    p = os.path.join(d, "disk.txt")
    return open(p).read().strip() if os.path.exists(p) else "dm-0"
def iostat(fh, dev):
    out, t, hdr = {}, None, None
    for line in fh:
        s = line.strip()
        if re.match(r"^\d\d/\d\d/\d{4} ", s):  # local time, plexsrv CST = UTC-6
            t = dt.datetime.strptime(s, "%m/%d/%Y %I:%M:%S %p").replace(tzinfo=dt.timezone(dt.timedelta(hours=-6))).timestamp()
        elif re.match(r"^\d{4}-\d\d-\d\dT", s):
            t = dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S%z").timestamp()
        elif s.startswith("Device"): hdr = s.split()
        elif hdr and t and s:
            out.setdefault(s.split()[0], []).append((t, dict(zip(hdr[1:], map(float, s.split()[1:])))))
    if out and dev not in out:
        busy = max(out, key=lambda k: sum(v["r/s"] + v["w/s"] for _, v in out[k]))
        print("iostat: no %s rows, using the busiest device %s" % (dev, busy), file=sys.stderr); dev = busy
    return out.get(dev, [])[1:]  # first report is since boot
def pct(xs, q): xs = sorted(xs); return xs[min(len(xs) - 1, int(q * len(xs)))] if xs else float("nan")
def mean(xs): return sum(xs) / len(xs) if xs else float("nan")
def report(d):
    name = os.path.basename(d.rstrip("/"))
    log = ANSI.sub("", op(os.path.join(d, "soak.log")).read())
    t0 = utc(re.search(r"^(\S+) .*bench started", log, re.M).group(1))
    rows = list(csv.DictReader(op(os.path.join(d, "soak.csv"))))
    n = max(float(r["docs_acked"]) for r in rows)
    ticks, prev = [], 0.0
    for r in rows:
        e = float(r["elapsed_s"])
        if .75 * n <= float(r["docs_acked"]) < n:
            h = f(r, "search_hybrid_p99_s") or 0
            m = max(f(r, k) or 0 for k in ("search_text_p99_s", "search_vector_p99_s", "search_hybrid_p99_s"))
            ticks.append((t0 + prev, t0 + e, h, m))
        prev = e
    w0, w1 = ticks[0][0], ticks[-1][1]
    merges = []
    for m in re.finditer(r"^(\S+) .*merged Segments .*tier=(\d+).*doc_keys=(\d+).* seconds=([\d.]+)", log, re.M):
        merges.append((utc(m.group(1)), int(m.group(2)), int(m.group(3)), float(m.group(4))))
    ds = re.search(r"\((\d+) docs/s\)", log)
    hg = re.search(r"search hybrid p99 ([\d.]+) s over docs \d+-", log)
    gates = re.findall(r"^soak gate: (.*): (ok|FAIL)", log, re.M)
    print("== %s  docs/s %s  hybrid gate %s ms  gates FAIL: %s" % (name, ds.group(1) if ds else "-", "%.1f" % (float(hg.group(1)) * 1e3) if hg else "-",
          sorted({g.split(" over")[0] for g, s in gates if s == "FAIL"}) or "none"))
    nt = len(ticks)
    big = [t for t in ticks if t[3] > .5]
    print("   ticks %d  h>250 %.1f%%  h>300 %.1f%%  any>500 %d (h>500 %d)" % (nt, 100 * sum(t[2] > .25 for t in ticks) / nt, 100 * sum(t[2] > .3 for t in ticks) / nt, len(big), sum(t[2] > .5 for t in ticks)))
    t3 = [e for e, tier, k, s in merges if tier >= 3]
    post = lambda t: any(e <= t[1] and t[0] <= e + 60 for e in t3)
    for nm, ts_ in (("post-tier-3 60 s", [t for t in ticks if post(t)]), ("excl. post-tier-3", [t for t in ticks if not post(t)])):
        if ts_: print("   %-17s ticks %d  h>250 %.1f%%  h>300 %.1f%%  any>500 %d" % (nm, len(ts_), 100 * sum(t[2] > .25 for t in ts_) / len(ts_), 100 * sum(t[2] > .3 for t in ts_) / len(ts_), sum(t[3] > .5 for t in ts_)))
    bsec = None
    for fn, iv in (("iostat.log", 5), ("iostat1.log", 1)):
        fh = op(os.path.join(d, fn))
        if not fh: continue
        io_ = [(t, v) for t, v in iostat(fh, disk(d)) if w0 <= t <= w1 + iv]
        if not io_: continue
        bur = [t for t, v in io_ if v["w_await"] > 10]
        bs = sorted(bur)
        def inb(a, b):  # tick [a, b] overlaps a burst interval (t - iv, t]
            import bisect
            i = bisect.bisect_right(bs, a)
            return i < len(bs) and bs[i] - iv < b
        tb = [t for t in ticks if inb(t[0], t[1])]; tr = [t for t in ticks if not inb(t[0], t[1])]
        p = lambda ts: sum(t[2] > .3 for t in ts) / len(ts) if ts else float("nan")
        ends = [m[0] for m in merges]
        near = sum(any(abs(e - (t - iv / 2)) <= 3 + iv / 2 for e in ends) for t in bur)
        wa = [v["w_await"] for t, v in io_]
        print("   %ds iostat: intervals %d, w_await>10 %.1f%% (%d, %d near a merge end), w_await p50/p99/max %.1f/%.1f/%.1f ms, wMB/s max %.0f, aqu max %.0f | ticks in burst %.1f%%: P(h>300) burst %.3f rest %.3f, any>500 in burst %d/%d, h>300 ticks in burst %.0f%%" % (
            iv, len(io_), 100 * len(bur) / len(io_), len(bur), near, pct(wa, .5), pct(wa, .99), max(wa), max(v["wMB/s"] for t, v in io_), max(v["aqu-sz"] for t, v in io_),
            100 * len(tb) / nt, p(tb), p(tr), sum(t[3] > .5 for t in tb), len(big), 100 * sum(t[2] > .3 for t in tb) / max(1, sum(t[2] > .3 for t in ticks))))
        if iv == 1: bsec = bs
    fh = op(os.path.join(d, "sys1.csv"))
    if fh:
        sr = [r for r in csv.DictReader(fh) if f(r, "epoch") and f(r, "allocstall") is not None]
        sr = [r for r in sr if w0 - 1 <= f(r, "epoch") <= w1 + 1]
        print("   sys1: seconds %d  Dirty peak %.0f MB p99 %.0f  Writeback peak %.0f MB  MemFree min %.0f MB  SwapFree min %.0f MB" % (len(sr),
            max(f(r, "dirty_kb") for r in sr) / 1e3, pct([f(r, "dirty_kb") for r in sr], .99) / 1e3, max(f(r, "writeback_kb") for r in sr) / 1e3,
            min(f(r, "memfree_kb") for r in sr) / 1e3, min(f(r, "swapfree_kb") for r in sr) / 1e3))
        C = ["allocstall", "pgscan_direct", "pgsteal_direct", "pgscan_kswapd", "pgmajfault", "pswpin", "pswpout", "workingset_refault_file", "compact_stall"]
        P = ["psi_mem_some_us", "psi_mem_full_us", "psi_io_some_us", "psi_io_full_us"]
        sec = []
        for a, b in zip(sr, sr[1:]):
            dtt = f(b, "epoch") - f(a, "epoch")
            if dtt <= 0: continue
            x = {k: (f(b, k) - f(a, k)) / dtt for k in C}
            x.update({k: (f(b, k) - f(a, k)) / dtt / 1e4 for k in P})
            x["t"] = f(b, "epoch"); sec.append(x)
        print("   totals over window: " + ", ".join("%s %.0f" % (k, f(sr[-1], k) - f(sr[0], k)) for k in C))
        import bisect
        def isb(t):
            if not bsec: return False
            i = bisect.bisect_left(bsec, t - .5); return i < len(bsec) and abs(bsec[i] - t) <= .5
        bt = sorted((a, b) for a, b, h, m in ticks if m > .5)
        def in500(t): return any(a - 1 <= t <= b + .5 for a, b in bt)
        for nm, ss in (("all", sec), ("burst s", [x for x in sec if isb(x["t"])]), ("rest s", [x for x in sec if not isb(x["t"])]), ("in >500 ticks", [x for x in sec if in500(x["t"])])):
            if not ss: continue
            print("   %-13s n %5d PSI%% mem some/full %.1f/%.1f io some/full %.1f/%.1f (max io full %.0f) | /s allocstall %.1f pgscan_direct %.0f pgscan_kswapd %.0f majflt %.0f pswpin %.1f pswpout %.1f refault %.0f compact_stall %.2f" % (
                nm, len(ss), *(mean([x[k] for x in ss]) for k in P), max(x["psi_io_full_us"] for x in ss), *(mean([x[k] for x in ss]) for k in ("allocstall", "pgscan_direct", "pgscan_kswapd", "pgmajfault", "pswpin", "pswpout", "workingset_refault_file", "compact_stall"))))
    by = {}
    for e, tier, k, s in merges: by.setdefault(tier, []).append((k, s, e))
    for tier in sorted(by):
        L = by[tier]; win = [x for x in L if x[2] - x[1] < w1 and x[2] > w0]
        print("   merges tier %d: n %d, median %.1f s, keys/s %.0f (all) | in window n %d, keys/s %.0f, median s %.1f%s" % (tier, len(L), st.median([s for k, s, e in L]),
            sum(k for k, s, e in L) / sum(s for k, s, e in L), len(win), sum(k for k, s, e in win) / sum(s for k, s, e in win) if win else float("nan"),
            st.median([s for k, s, e in win]) if win else float("nan"),
            "" if tier < 2 else "  [" + "; ".join("%.1fM %.0fs@%.0f" % (k / 1e6, s, e - t0) for k, s, e in L) + "]"))
for d in sys.argv[1:]: report(d)
