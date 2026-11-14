"""Usage: python3 -I a20.py BASE_DIRS(comma) RUN_DIR...: 20M 1-Shard soak report. Gate window .75 n <= docs < end (as the soak)
(ingest). Per run: docs/s, all gate lines, per-tick medians, heap beyond pools, fds, big merges and
per-tick p50 inside/outside them; then pooled base vs each run with a Mann-Whitney z."""
import csv, datetime, math, os, re, statistics as st, sys
ANSI = re.compile(r"\x1b\[[0-9;]*m")
K = ["search_text_p50_s", "search_vector_p50_s", "search_hybrid_p50_s", "search_text_p99_s",
     "search_vector_p99_s", "search_hybrid_p99_s", "get_p99_s", "cpu_searcher_cores",
     "fs_read_bytes_per_search", "fs_pack_opens_per_s"]
def f(r, k):
    try: return float(r[k])
    except (KeyError, ValueError, TypeError): return None
def vals(rs, k):
    return [v for v in (f(r, k) for r in rs) if v is not None and v > 0]
def mw(a, b):
    allv = sorted([(v, 0) for v in a] + [(v, 1) for v in b])
    rk, i = {}, 0
    while i < len(allv):
        j = i
        while j < len(allv) and allv[j][0] == allv[i][0]: j += 1
        for x in range(i, j): rk[x] = (i + j + 1) / 2
        i = j
    rb = sum(rk[x] for x, (v, g) in enumerate(allv) if g == 1)
    n1, n2 = len(a), len(b)
    return (rb - n2 * (n2 + 1) / 2 - n1 * n2 / 2) / math.sqrt(n1 * n2 * (n1 + n2 + 1) / 12)
def ts(line):
    return datetime.datetime.fromisoformat(line[:26])
def report(d):
    rows = list(csv.DictReader(open(os.path.join(d, "soak.csv"))))
    n = max(float(r["docs_acked"]) for r in rows)
    w = [r for r in rows if .75 * n <= float(r["docs_acked"]) < n]
    log = ANSI.sub("", open(os.path.join(d, "soak.log"), errors="replace").read())
    ds = re.search(r"\((\d+) docs/s\)", log)
    gates = re.findall(r"^soak gate: (.*): (ok|FAIL)", log, re.M)
    fails = [g for g, s in gates if s == "FAIL"]
    name = os.path.basename(d.rstrip("/"))
    print("== %s: docs/s %s | gates %d ok, FAIL %s" % (name, ds.group(1) if ds else "-", len(gates) - len(fails), fails or "none"))
    for g, s in gates:
        if any(x in g for x in ("search", "get p99", "engine resident", "unaccounted", "grew", "stall", "recall")):
            print("   gate: %s: %s" % (g, s))
    med = lambda k, s=1e3: st.median(vals(w, k)) * s if vals(w, k) else float("nan")
    print("   per-tick med %gM-end p50 t/v/h %.2f/%.2f/%.2f  p99 t/v/h %.1f/%.1f/%.1f  get p99 %.3f ms | searcher cores %.2f | read/search %.1f MB | Pack opens/s mean(all) %.0f med(win) %.0f | ticks %d" % (.75 * n / 1e6,
        *(med(k) for k in K[:7]), med(K[7], 1), med(K[8], 1e-6),
        st.mean(vals(rows, K[9])) if vals(rows, K[9]) else float("nan"), med(K[9], 1), len(w)))
    for k in K[3:6]:
        v = vals(w, k)
        if v: print("   %s per-tick p90 %.1f max %.1f ms" % (k, sorted(v)[int(0.9 * len(v))] * 1e3, max(v) * 1e3))
    if len(w) > 2:
        t = float(w[-1]["elapsed_s"]) - float(w[0]["elapsed_s"])
        print("   searches/s %.1f in window, elapsed %.0f-%.0f s" % ((float(w[-1]["searches"]) - float(w[0]["searches"])) / t, float(w[0]["elapsed_s"]), float(w[-1]["elapsed_s"])))
    # Heap beyond pools: heap_in_use - harness - pools (- tick 0 baseline when the CSV has one).
    pk = [k for k in rows[0] if k.startswith("pool_") and k.endswith("_bytes") and not k.endswith("_budget_bytes")]
    base = next((f(r, "heap_in_use_bytes") for r in rows if r["tick"] == "0"), None) or 0
    hb = [(f(r, "heap_in_use_bytes") - (f(r, "harness_bytes") or 0) - sum(f(r, k) or 0 for k in pk) - base, r) for r in rows[1:] if f(r, "heap_in_use_bytes")]
    hw = [h for h, r in hb if .75 * n <= float(r["docs_acked"]) < n]
    if hb:
        mx = max(hb, key=lambda x: x[0])
        print("   heap beyond pools (tick-0 baseline %.0f MB subtracted): run max %.0f MB at %.1fM docs, window med %.0f max %.0f MB, last %.0f MB" % (
            base / 1e6, mx[0] / 1e6, float(mx[1]["docs_acked"]) / 1e6, st.median(hw) / 1e6 if hw else float("nan"), max(hw) / 1e6 if hw else float("nan"), hb[-1][0] / 1e6))
    er = vals(rows, "engine_resident_bytes")
    print("   engine_resident max (CSV) %.0f MB" % (max(er) / 1e6))
    fp = os.path.join(d, "fds.csv")
    if os.path.exists(fp):
        fr = list(csv.DictReader(open(fp)))
        fd = [(int(r["fds"]), r) for r in fr if (r["fds"] or "").strip().isdigit()]
        if fd:
            m = max(fd, key=lambda x: x[0])
            print("   open fds peak %d at %s docs (threads peak %d)" % (m[0], m[1]["docs_acked"], max(int(r["threads"]) for r in fr if (r["threads"] or "").strip().isdigit())))
    # Big merges (tier >= 2) overlapping the window, by elapsed s from the bench start.
    t0 = ts(re.search(r"^(\S+) .*bench started", log, re.M).group(1))
    tw0, tw1 = (float(w[0]["elapsed_s"]), float(w[-1]["elapsed_s"])) if w else (0, 0)
    for m in re.finditer(r"^(\S+) .*merged Segments .*tier=(\d+).*doc_keys=(\d+).* seconds=([\d.]+)", log, re.M):
        if int(m.group(2)) < 2: continue
        end = (ts(m.group(1)) - t0).total_seconds(); beg = end - float(m.group(4))
        ov = beg < tw1 and end > tw0
        print("   merge tier %s doc_keys %.1fM %.0f s, elapsed %.0f-%.0f%s" % (m.group(2), int(m.group(3)) / 1e6, float(m.group(4)), beg, end, "  << IN GATE WINDOW" if ov else ""))
        if ov and int(m.group(2)) >= 3:
            inn = [r for r in w if beg <= float(r["elapsed_s"]) <= end]
            out = [r for r in w if not beg <= float(r["elapsed_s"]) <= end]
            for nm, rs in (("in merge", inn), ("outside", out)):
                mm = lambda k: st.median(vals(rs, k)) * 1e3 if vals(rs, k) else float("nan")
                print("      %-8s ticks %4d p50 t/v/h %.1f/%.1f/%.1f p99 t/v/h %.1f/%.1f/%.1f" % (nm, len(rs), *(mm(k) for k in K[:6])))
    return w
base = [x for x in sys.argv[1].split(",") if x]
B = []
for d in base: B += report(d)
for d in sys.argv[2:]:
    R = report(d)
    if B:
        for k in K[:9]:
            a, b = vals(B, k), vals(R, k)
            if a and b: print("   %-26s base %.4g run %.4g (%+.1f%%) z %+.2f" % (k, st.median(a), st.median(b), 100 * (st.median(b) / st.median(a) - 1), mw(a, b)))
