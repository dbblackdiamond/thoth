"""thoth-ng-yyyx.25: summarises a run.sh results directory, one Node against N Nodes. Prints the
summary as markdown and writes summary.json beside it.

Per setup it reads api.json (ingest, recall@10 through Node 1), placement.json (which Node
holds each Shard), cpu.txt (each Server's utime + stime before and after each phase, and over
10 s idle windows, once the CPU settled and after the searches) and search-load's
<kind>-<rate>.json. A phase's CPU is summed over every Server and the lower idle rate times its
length taken off; per search, it is that
over the requests sent. X, a kind's extra CPU per search spread, is over all its rates. The
ceiling over N hosts is a projection from it, not a measurement: N / (1 + X) times one Node's
CPU-bound ceiling (its cores over its CPU per search).

Usage: python3 -I summarize.py <results dir> | python3 -I summarize.py --self-check"""
import json
import sys
import tempfile
from pathlib import Path


def params(d):
    lines = (d / "params.env").read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if "=" in line)


def cores(spec):
    """Cores in a taskset list, e.g. 0-2,5 is 4."""
    n = 0
    for part in spec.split(","):
        lo, _, hi = part.partition("-")
        n += int(hi) - int(lo) + 1 if hi else 1
    return n


def cpu(d):
    """Label -> (epoch seconds, CPU seconds summed over the Servers)."""
    out = {}
    for line in (d / "cpu.txt").read_text().splitlines():
        label, t, *each = line.split()
        out[label] = (float(t), sum(float(c) for c in each))
    return out


def setup(d, modes, rates):
    c = cpu(d)
    since = lambda a, b: (c[b][0] - c[a][0], c[b][1] - c[a][1])
    rate = lambda w: (lambda s, u: u / s)(*since(f"{w}-start", f"{w}-end"))
    before, after = rate("idle"), rate("idle-after")
    # Background work left from ingest that stops during the phases is not the searches' cost,
    # and subtracting the higher rate would hide some of theirs.
    idle = min(before, after)
    phases = {}
    for mode in modes:
        for rate in rates:
            s = json.loads((d / f"{mode}-{rate}.json").read_text())
            seconds, used = since(f"{mode}-{rate}-start", f"{mode}-{rate}-end")
            net = used - idle * seconds
            phases[f"{mode}-{rate}"] = {
                "mode": mode, "rate": rate, "requests": s["requests"], "successful": s["successful"],
                "requests_per_s": s["requests_per_s"], "p50_ms": s["latency_ms"]["p50"],
                "p99_ms": s["latency_ms"]["p99"], "answers_429": s["answers_429"],
                "failures": sum(s["failures"].values()), "cpu_s": used, "cpu_net_s": net,
                "seconds": seconds, "cores": used / seconds,
                "cpu_ms_per_search": 1e3 * net / max(s["requests"], 1),
            }
    api = json.loads((d / "api.json").read_text())
    placement = json.loads((d / "placement.json").read_text())
    bench = next(c for c in placement["collections"] if c["name"] == "bench")
    return {
        "idle_cores": idle,
        "idle_cores_before": before,
        "idle_cores_after": after,
        "docs": api["docs"],
        "ingest_docs_per_s": api["ingest"]["closed"]["documents_per_s"],
        "searchable_s": api["searchable_seconds"],
        "recall_at_10": api["recall_at_10"],
        "recall_queries": api["recall_queries"],
        "recall_truth": api["recall_truth"],
        "api_failures": api["failures"],
        "shard_nodes": [s["placement"] for s in bench["shards"]],
        "phases": phases,
    }


def compute(d):
    p = params(d)
    modes, rates = p["MODES"].split(), [int(r) for r in p["RATES"].split()]
    one, spread = (setup(d / name, modes, rates) for name in ("one", "spread"))
    n = len(p["SPREAD_CORES"].split())
    one_cores = cores(p["ONE_CORES"])
    projection = {}
    for mode in modes:
        per = lambda s: 1e3 * sum(s["phases"][f"{mode}-{r}"]["cpu_net_s"] for r in rates) / max(
            sum(s["phases"][f"{mode}-{r}"]["requests"] for r in rates), 1)
        a, b = per(one), per(spread)
        x = b / a - 1
        ceiling = 1e3 * one_cores / a
        projection[mode] = {
            "cpu_ms_one": a, "cpu_ms_spread": b, "x": x,
            "extra_ms_per_remote_node": (b - a) / (n - 1),
            "one_node_cpu_bound_per_s": ceiling, "factor": n / (1 + x),
            "projected_per_s": n / (1 + x) * ceiling,
        }
    distinct = len({tuple(s) for s in spread["shard_nodes"]})
    return {"params": p, "nodes": n, "one_cores": one_cores, "one": one, "spread": spread,
            "one_shard_per_node": distinct == n == len(spread["shard_nodes"])
            and all(len(s) == 1 for s in spread["shard_nodes"]),
            "projection": projection}


def render(r):
    p, one, spread, n = r["params"], r["one"], r["spread"], r["nodes"]
    f = lambda x, k=1: "-" if x is None else f"{x:.{k}f}"
    rec = lambda s: f"{f(s['recall_at_10'], 4)} over {s['recall_queries']} queries ({s['recall_truth']})"
    if None in (one["recall_at_10"], spread["recall_at_10"]):
        verdict = "not compared: a setup has no recall (no truth for the documents stored)"
    else:
        diff = spread["recall_at_10"] - one["recall_at_10"]
        hits = round(diff * 10 * one["recall_queries"])
        verdict = "equal" if hits == 0 else (
            f"spread - one: {diff:+.4f}, {hits:+d} of {10 * one['recall_queries']} neighbours "
            "(each setup builds its own Segments and Codebook, so the ANN's approximation differs)")
    idle = lambda s: f"{f(s['idle_cores_before'], 3)} before / {f(s['idle_cores_after'], 3)} after"
    turns = lambda spec: max(1, cores(spec) * 3 // 10)  # cpu.max_searching_cores at 0
    out = [
        f"# Spread-search bar: one Node against {n} Nodes, one host (thoth-ng-yyyx.25)",
        "",
        f"- {one['docs']:,} documents of `{p['SET']}` ({p['DIMS']} dims), {n} Shards, commit {p['COMMIT']}",
        f"- one Node: cores {p['ONE_CORES']}; {n} Nodes: cores {p['SPREAD_CORES']} (one Shard per Node: "
        f"{'yes' if r['one_shard_per_node'] else 'NO'}); pinned with taskset: {p['TASKSET']}",
        f"- read caches: each of the {n} Nodes {p['MEM_SCALE']}x the engine defaults, the one Node "
        f"{int(p['MEM_SCALE']) * n}x; engine search turns (30% of cores, at least 1): one Node "
        f"{turns(p['ONE_CORES'])}, each spread Node {turns(p['SPREAD_CORES'].split()[0])}; "
        f"max_searches_in_flight {p['IN_FLIGHT']} (0: 4 x the turns x the Nodes) on every Node; "
        f"load generator: {p['LOAD_CORES'] or 'not pinned'}"
        f"{', remote (' + p['SRV_SSH'] + ')' if p['SRV_SSH'] else ', this host'}",
        f"- ingest and recall through Node 1; searches sent to every Node in turn (search-load "
        f"--url list), {p['DURATION']} per rate, one search a second per user",
        f"- idle Servers, cores before / after the searches, the lower subtracted from each phase: "
        f"one {idle(one)}, spread {idle(spread)}",
        f"- ingest (closed loop, through Node 1): one {f(one['ingest_docs_per_s'], 0)} docs/s, spread "
        f"{f(spread['ingest_docs_per_s'], 0)} docs/s; searchable after {f(one['searchable_s'])} s / "
        f"{f(spread['searchable_s'])} s",
        "",
        "## Recall@10",
        "",
        f"- one Node: {rec(one)}",
        f"- {n} Nodes: {rec(spread)}",
        f"- {verdict}",
        "",
        "## Latency and CPU at low load",
        "",
        "CPU is utime + stime summed over every Server process, idle rate subtracted, per search sent.",
        "",
        "| kind | rate/s | p50 ms one | p50 ms spread | p99 ms one | p99 ms spread | CPU ms/search one | spread | X | 429s one / spread | failed one / spread |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for key, a in one["phases"].items():
        b = spread["phases"][key]
        x = b["cpu_ms_per_search"] / a["cpu_ms_per_search"] - 1 if a["cpu_ms_per_search"] > 0 else None
        out.append(
            f"| {a['mode']} | {a['rate']} | {f(a['p50_ms'], 2)} | {f(b['p50_ms'], 2)} | {f(a['p99_ms'], 2)} | "
            f"{f(b['p99_ms'], 2)} | {f(a['cpu_ms_per_search'], 2)} | {f(b['cpu_ms_per_search'], 2)} | "
            f"{f(x, 2)} | {a['answers_429']} / {b['answers_429']} | {a['failures']} / {b['failures']} |")
    out += [
        "",
        f"## Projected ceiling over {n} hosts (a projection, not a measurement)",
        "",
        f"X: a kind's extra CPU per search spread, over all its rates. One Node's ceiling: its {r['one_cores']} "
        f"cores over its CPU per search (CPU-bound, no other work). Projected: {n} / (1 + X) times it.",
        "",
        f"| kind | CPU ms/search one | spread | X | extra ms per remote Node | one Node ceiling/s | {n}/(1+X) | projected {n}-host ceiling/s |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for mode, j in r["projection"].items():
        out.append(
            f"| {mode} | {f(j['cpu_ms_one'], 2)} | {f(j['cpu_ms_spread'], 2)} | {f(j['x'], 2)} | "
            f"{f(j['extra_ms_per_remote_node'], 2)} | {f(j['one_node_cpu_bound_per_s'], 0)} | "
            f"{f(j['factor'], 2)} | {f(j['projected_per_s'], 0)} |")
    failures = one["api_failures"] + spread["api_failures"]
    if failures:
        out += ["", "## Failures", ""] + [f"- {x}" for x in failures]
    return "\n".join(out)


def self_check():
    with tempfile.TemporaryDirectory() as t:
        d = Path(t)
        (d / "params.env").write_text(
            "DOCS=10\nDIMS=4\nSET=/s\nCOMMIT=x\nONE_CORES=0-3\nSPREAD_CORES=0 1 2 3\nLOAD_CORES=\n"
            "RATES=10\nMODES=hybrid\nDURATION=10s\nMEM_SCALE=1\nIN_FLIGHT=64\nSRV_SSH=\nSRV_HOST=h\nTASKSET=no\n")
        # Idle 0.01 core; 100 searches over 10 s: 1.0 s of CPU one (0.9 net), 1.35 s spread (1.25).
        for name, nodes, used in (("one", ["a"] * 4, 1.0), ("spread", ["a", "b", "c", "d"], 1.35)):
            s = d / name
            s.mkdir()
            k = len(set(nodes))
            (s / "cpu.txt").write_text(
                f"idle-start 0 {' '.join(['0'] * k)}\nidle-end 10 {' '.join([str(0.1 / k)] * k)}\n"
                f"hybrid-10-start 20 {' '.join(['1'] * k)}\nhybrid-10-end 30 {' '.join([str(1 + used / k)] * k)}\n"
                # A higher idle rate after the searches: the lower one is subtracted.
                f"idle-after-start 40 {' '.join(['3'] * k)}\nidle-after-end 50 {' '.join([str(3 + 0.5 / k)] * k)}\n")
            (s / "hybrid-10.json").write_text(json.dumps({
                "requests": 100, "successful": 100, "requests_per_s": 10, "answers_429": 0, "failures": {},
                "latency_ms": {"p50": 5, "p99": 9}}))
            (s / "api.json").write_text(json.dumps({
                "docs": 10, "ingest": {"closed": {"documents_per_s": 1}}, "searchable_seconds": 1,
                "recall_at_10": 0.95, "recall_queries": 100, "recall_truth": "exact", "failures": []}))
            (s / "placement.json").write_text(json.dumps({"collections": [{"name": "bench", "shards": [
                {"placement": [n]} for n in nodes]}]}))
        r = compute(d)
        j = r["projection"]["hybrid"]
        assert abs(j["cpu_ms_one"] - 9) < 1e-9 and abs(j["cpu_ms_spread"] - 12.5) < 1e-9, j
        assert abs(j["x"] - 3.5 / 9) < 1e-9 and abs(j["extra_ms_per_remote_node"] - 3.5 / 3) < 1e-9, j
        assert abs(j["projected_per_s"] - 4 / (1 + 3.5 / 9) * 4000 / 9) < 1e-6, j
        assert r["one_shard_per_node"]
        text = render(r)
        assert "| hybrid | 10 | 5.00 | 5.00 | 9.00 | 9.00 | 9.00 | 12.50 | 0.39 |" in text, text
        assert "- equal" in text
        assert "search turns (30% of cores, at least 1): one Node 1, each spread Node 1" in text, text
    print("self-check ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-check"]:
        self_check()
    else:
        d = Path(sys.argv[1])
        r = compute(d)
        (d / "summary.json").write_text(json.dumps(r, indent=1))
        print(render(r))
