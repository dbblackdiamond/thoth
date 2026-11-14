"""python3 -I mt.py BASE_DIRS(comma) RUN_DIRS(comma): ksji memtable side and pooled stats.
Per dir: docs/s, memtable pool gate line, peak/budget, flush estimate (ticks where pool_memtable_bytes fell
> 8 MB; base: a landed flush frees its write buffer, ksji: the kept memtable is released at the next rotation),
fjall table files (footprint.csv), fjall write bytes / CPU over ingest. Gate window .75 n <= docs < end (ingest), as the soak.
Then pooled RUN vs pooled BASE gate windows, Mann-Whitney z (as a20.py): per-tick docs/s, per-30 s docs/s,
p50/p99 t/v/h, get p99, searcher cores, fjall CPU and write bytes/s."""
import csv, math, os, re, statistics as st, sys
MB = 1e6
def num(r, k):
    try: return float(r[k])
    except (KeyError, ValueError, TypeError): return None
def mw(a, b):
    allv = sorted([(v, 0) for v in a] + [(v, 1) for v in b]); rk, i = {}, 0
    while i < len(allv):
        j = i
        while j < len(allv) and allv[j][0] == allv[i][0]: j += 1
        for x in range(i, j): rk[x] = (i + j + 1) / 2
        i = j
    rb = sum(rk[x] for x, (v, g) in enumerate(allv) if g == 1); n1, n2 = len(a), len(b)
    return (rb - n2 * (n2 + 1) / 2 - n1 * n2 / 2) / math.sqrt(n1 * n2 * (n1 + n2 + 1) / 12)
def load(d):
    rows = list(csv.DictReader(open(os.path.join(d, "soak.csv"))))
    n = max(float(r["docs_acked"]) for r in rows)
    # per-tick docs/s, attached to the tick that ends the interval
    for a, b in zip(rows, rows[1:]):
        dt = float(b["elapsed_s"]) - float(a["elapsed_s"])
        b["docs_per_s"] = (float(b["docs_acked"]) - float(a["docs_acked"])) / dt if dt > 0 else None
    fw = [k for k in rows[0] if k.startswith("fs_write_") and k.endswith("_bytes_per_s")]
    for r in rows:  # process disk writes the engine's Fs did not count: fjall (own IO) and the rest
        dw = num(r, "disk_write_bytes_per_s")
        r["unfs_write_bytes_per_s"] = None if dw is None else dw - sum(num(r, k) or 0 for k in fw)
    ing = [r for r in rows[1:] if float(r["docs_acked"]) < n]
    w = [r for r in ing if float(r["docs_acked"]) >= .75 * n]
    return rows, ing, w, n
def bins(rs, s=30):  # docs/s per s-second bin of contiguous ticks
    out, a = [], rs[0]
    for r in rs[1:]:
        if float(r["elapsed_s"]) - float(a["elapsed_s"]) >= s:
            out.append((float(r["docs_acked"]) - float(a["docs_acked"])) / (float(r["elapsed_s"]) - float(a["elapsed_s"]))); a = r
    return out
def integ(rs, k):
    t = 0.0
    for a, b in zip(rs, rs[1:]):
        v = num(b, k)
        if v is not None: t += v * (float(b["elapsed_s"]) - float(a["elapsed_s"]))
    return t
def report(d):
    rows, ing, w, n = load(d)
    log = re.sub(r"\x1b\[[0-9;]*m", "", open(os.path.join(d, "soak.log"), errors="replace").read())
    m = re.search(r"in ([\d.]+) s \((\d+) docs/s\)", log)
    print("== %s: docs/s %s, ingest %s s" % (os.path.basename(d.rstrip("/")), m.group(2) if m else "?", m.group(1) if m else "?"))
    for g in re.findall(r"gate: pool memtable .*", log): print("   " + g)
    mt = [num(r, "pool_memtable_bytes") or 0 for r in rows]
    bud = num(rows[-1], "pool_memtable_budget_bytes")
    imt = [num(r, "pool_memtable_bytes") or 0 for r in ing]
    print("   memtable pool peak %.1f MB / budget %.1f MB (%.0f%%), ingest median %.1f MB, gate-window median %.1f MB" % (
        max(mt) / MB, bud / MB, 100 * max(mt) / bud, st.median(imt) / MB, st.median(num(r, "pool_memtable_bytes") or 0 for r in w) / MB))
    for thr in (8, 4):
        dr = sum(1 for a, b in zip(imt, imt[1:]) if a - b > thr * MB)
        dw = sum(1 for a, b in zip(w, w[1:]) if (num(a, "pool_memtable_bytes") or 0) - (num(b, "pool_memtable_bytes") or 0) > thr * MB)
        print("   pool drops > %d MB between ticks: ingest %d (%.2f per M docs), gate window %d" % (thr, dr, dr / (n / 1e6), dw))
    fp = list(csv.DictReader(open(os.path.join(d, "footprint.csv"))))
    for kind in ("fjall_tables", "fjall_journal"):
        f = [(int(r["files"]), int(r["bytes"]), r) for r in fp if r["kind"] == kind]
        fi = [x for x in f if x[2]["docs_acked"] and float(x[2]["docs_acked"]) < n]
        fw = [x for x in fi if float(x[2]["docs_acked"]) >= .75 * n]
        end = next((x for x in f if x[2]["docs_acked"] and float(x[2]["docs_acked"]) >= n), f[-1])
        print("   %s files: max %d, ingest median %.0f, gate-window median %.0f max %d, at ingest end %d, last %d | bytes max %.0f MB, at ingest end %.0f MB" % (
            kind, max(x[0] for x in f), st.median(x[0] for x in fi), st.median(x[0] for x in fw), max(x[0] for x in fw), end[0], f[-1][0],
            max(x[1] for x in f) / MB, end[1] / MB))
    fwb, dwb = integ(ing, "unfs_write_bytes_per_s"), integ(ing, "disk_write_bytes_per_s")
    print("   ingest: process disk writes %.0f MB, of which not through the engine Fs (fjall + other) %.0f MB (%.1f B/doc) | fjall cores med %.3f mean %.3f (cpu-s %.0f); writer cores mean %.2f" % (
        dwb / MB, fwb / MB, fwb / n,
        st.median(num(r, "cpu_fjall_cores") or 0 for r in ing), st.mean(num(r, "cpu_fjall_cores") or 0 for r in ing), integ(ing, "cpu_fjall_cores"),
        st.mean(num(r, "cpu_writer_cores") or 0 for r in ing)))
    print("   per-tick docs/s median: ingest %.0f, gate window %.0f; 30 s bins median ingest %.0f, window %.0f" % (
        st.median(r["docs_per_s"] for r in ing if r.get("docs_per_s") is not None), st.median(r["docs_per_s"] for r in w if r.get("docs_per_s") is not None),
        st.median(bins(ing)), st.median(bins(w))))
    return ing, w
B, R = [], []
for d in sys.argv[1].split(","): B.append(report(d))
for d in sys.argv[2].split(","): R.append(report(d))
K = [("docs_per_s", 1), ("search_text_p50_s", 1e3), ("search_vector_p50_s", 1e3), ("search_hybrid_p50_s", 1e3), ("search_text_p99_s", 1e3),
     ("search_vector_p99_s", 1e3), ("search_hybrid_p99_s", 1e3), ("get_p99_s", 1e3), ("cpu_searcher_cores", 1), ("cpu_fjall_cores", 1),
     ("unfs_write_bytes_per_s", 1e-6), ("disk_write_bytes_per_s", 1e-6), ("cpu_writer_cores", 1)]
for lab, idx in (("gate window", 1), ("whole ingest", 0)):
    print("pooled RUN vs pooled BASE, %s, per tick (MW z > 0: run higher)" % lab)
    pb = [r for x in B for r in x[idx]]; pr = [r for x in R for r in x[idx]]
    for k, s in K:
        pos = k not in ("docs_per_s", "cpu_fjall_cores", "unfs_write_bytes_per_s", "disk_write_bytes_per_s")
        a = [v for v in (num(r, k) for r in pb) if v is not None and (v > 0 or not pos)]
        b = [v for v in (num(r, k) for r in pr) if v is not None and (v > 0 or not pos)]
        if a and b: print("   %-28s base %9.4g run %9.4g (%+.1f%%) mean %+.1f%% z %+.2f  n %d/%d" % (k, st.median(a) * s, st.median(b) * s,
            100 * (st.median(b) / st.median(a) - 1) if st.median(a) else float("nan"), 100 * (st.mean(b) / st.mean(a) - 1) if st.mean(a) else float("nan"), mw(a, b), len(a), len(b)))
    a = [v for x in B for v in bins(x[idx])]; b = [v for x in R for v in bins(x[idx])]
    print("   %-28s base %9.4g run %9.4g (%+.1f%%) mean %+.1f%% z %+.2f  n %d/%d" % ("docs/s 30 s bins", st.median(a), st.median(b), 100 * (st.median(b) / st.median(a) - 1), 100 * (st.mean(b) / st.mean(a) - 1), mw(a, b), len(a), len(b)))
