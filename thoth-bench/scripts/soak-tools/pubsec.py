"""python3 -I pubsec.py RUN_DIR [FROM TO]: per second around the (last) tier-3 publish, FROM..TO s after it
(default -10..20): DATA's disk (hm.disk) r/s, rMB/s, r_await, w/s, %util (iostat1) and PSI io some/full %, pgmajfault/s,
refault/s (sys1)."""
import csv, os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.argv, _a = sys.argv[:1], sys.argv; from hm import op, iostat, disk, utc, ANSI, f; sys.argv = _a
d = sys.argv[1]
lo, hi = (float(sys.argv[2]), float(sys.argv[3])) if len(sys.argv) > 3 else (-10, 20)
log = ANSI.sub("", op(os.path.join(d, "soak.log")).read())
pubs = [utc(m.group(1)) for m in re.finditer(r"^(\S+) .*merged Segments .*tier=3", log, re.M)]
if not pubs: sys.exit(print("no tier-3 publish in this run") or 0)
pub = pubs[-1]
io = {round(t - pub): v for t, v in iostat(op(os.path.join(d, "iostat1.log")), disk(d)) if lo - 1 <= t - pub <= hi + 1}
sr = [r for r in csv.DictReader(op(os.path.join(d, "sys1.csv"))) if f(r, "epoch") and f(r, "psi_io_some_us") is not None]
ps = {}
for a, b in zip(sr, sr[1:]):
    dt = f(b, "epoch") - f(a, "epoch")
    if dt > 0 and lo - 1 <= f(b, "epoch") - pub <= hi + 1:
        ps[round(f(b, "epoch") - pub)] = [(f(b, k) - f(a, k)) / dt / (1e4 if k.startswith("psi") else 1) for k in ("psi_io_some_us", "psi_io_full_us", "pgmajfault", "workingset_refault_file")]
print("s after publish | r/s rMB/s r_await w/s util | PSI io some/full majflt/s refault/s")
for s in range(int(lo), int(hi) + 1):
    v, p = io.get(s), ps.get(s)
    print("%+4d | %s | %s" % (s, "%6.0f %6.1f %5.2f %5.0f %4.0f" % (v["r/s"], v["rMB/s"], v["r_await"], v["w/s"], v["%util"]) if v else "-",
                              "%5.1f %5.1f %5.0f %6.0f" % tuple(p) if p else "-"))
