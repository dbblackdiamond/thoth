"""Summarizes the mzk2.11 sweep: per Shard count, the Server's threads, RSS, open files and CPU
in each phase (from samples-N.tsv, one line a second), and the api workload's report."""
import json
import statistics
import sys
from pathlib import Path

HZ = 100  # clock ticks a second (getconf CLK_TCK on plexsrv)


def phases(path):
    rows = {}
    for line in path.read_text().split("\n"):
        f = line.split()
        if len(f) != 6:
            continue
        t, phase, threads, rss, fds, ticks = f
        rows.setdefault(phase, []).append((int(t), int(threads), int(rss), int(fds), int(ticks)))
    return rows


def cores(rows):
    """Mean CPU in cores over the phase."""
    if len(rows) < 2 or rows[-1][0] == rows[0][0]:
        return float("nan")
    return (rows[-1][4] - rows[0][4]) / HZ / (rows[-1][0] - rows[0][0])


def main(d):
    d = Path(d)
    counts = sorted(int(p.stem.split("-")[1]) for p in d.glob("samples-*.tsv"))
    print("N | idle-empty thr / RSS MiB / fds / cores | bench max thr / max RSS MiB / max fds / cores "
          "| idle-data thr / RSS MiB / fds / cores | data GiB")
    out = {}
    for n in counts:
        p = phases(d / f"samples-{n}.tsv")
        def steady(name):
            rows = p.get(name, [])[5:]  # past the first seconds of the phase
            if not rows:
                return None
            return (statistics.median(r[1] for r in rows), statistics.median(r[2] for r in rows) / 1024,
                    statistics.median(r[3] for r in rows), cores(rows))
        bench = p.get("bench", [])
        peak = (max(r[1] for r in bench), max(r[2] for r in bench) / 1024, max(r[3] for r in bench),
                cores(bench)) if bench else None
        data = d / f"data-bytes-{n}.txt"
        gib = int(data.read_text()) / 2**30 if data.exists() else float("nan")
        row = {"baseline": steady("baseline"), "idle_empty": steady("idle-empty"), "bench": peak,
               "idle_data": steady("idle-data"), "data_gib": gib}
        report = d / f"report-{n}.json"
        if report.exists():
            r = json.loads(report.read_text())
            row["report"] = {
                "ingest_closed_docs_s": r["ingest"]["closed"]["documents_per_s"],
                "ingest_closed_p99_s": r["ingest"]["closed"]["latency_s"]["p99"],
                "ingest_open_p99_s": r["ingest"]["open"]["latency_s"]["p99"],
                "ingest_open_dropped": r["ingest"]["open"]["dropped"],
                "searchable_s": r["searchable_seconds"],
                "search_closed_rps": r["search"]["closed"]["requests_per_s"],
                "search_closed_p50_s": r["search"]["closed"]["latency_s"]["p50"],
                "search_closed_p99_s": r["search"]["closed"]["latency_s"]["p99"],
                "search_open_p99_s": r["search"]["open"]["latency_s"]["p99"],
                "recall_at_10": r["recall_at_10"],
                "failures": r["failures"],
            }
        out[n] = row
        fmt = lambda s: "-" if s is None else f"{s[0]:.0f} / {s[1]:.0f} / {s[2]:.0f} / {s[3]:.2f}"
        print(f"{n} | {fmt(row['idle_empty'])} | {fmt(peak)} | {fmt(row['idle_data'])} | {gib:.2f}")
    print()
    print("N | baseline thr / RSS MiB | ingest closed docs/s, p99 | open p99, dropped | searchable s "
          "| search closed rps, p50, p99 | open p99 | recall@10 | failures")
    for n, row in out.items():
        b = row["baseline"]
        r = row.get("report")
        if not r:
            print(f"{n} | {b[0]:.0f} / {b[1]:.0f} | (no report)")
            continue
        print(f"{n} | {b[0]:.0f} / {b[1]:.0f} | {r['ingest_closed_docs_s']:.0f}, {r['ingest_closed_p99_s']*1e3:.0f} ms"
              f" | {r['ingest_open_p99_s']*1e3:.0f} ms, {r['ingest_open_dropped']} | {r['searchable_s']:.0f}"
              f" | {r['search_closed_rps']:.0f}, {r['search_closed_p50_s']*1e3:.1f} ms, {r['search_closed_p99_s']*1e3:.1f} ms"
              f" | {r['search_open_p99_s']*1e3:.1f} ms | {r['recall_at_10']} | {len(r['failures'])}")
    (d / "summary.json").write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main(sys.argv[1])
