"""thoth-ng-yyyx.25: summarises a run.sh results directory, one Node against N Nodes. Prints the
summary as markdown and writes summary.json beside it.

Per setup it reads api.json (ingest, recall@10 through Node 1), placement.json (which Node
holds each Shard), cpu.txt (each Server's utime + stime before and after each phase, and over
10 s idle windows, once the CPU settled and after the searches), client.txt (the client's CPU
around each phase), search-load's <kind>-<rate>.json and the sweep's sweep-<kind>-<rate>.json.
A phase's CPU is summed over every Server and the lower idle rate times its length taken off;
per search, it is that over the requests sent. X, a kind's extra CPU per search spread, is over
all its rates. The ceiling over N hosts is a projection from it, not a measurement:
N / (1 + X) times one Node's CPU-bound ceiling (its cores over its CPU per search). The
searches a second at saturation are measured: the most answered a second by a run that holds
(`holds`). In the HOSTS mode (thoth-ng-yyyx.66.1) the ingest is the one setup's ingest.json,
and the RTTs (rtt.txt), the Moves (moves.tsv) and each phase's seconds (times.txt) are added.

Usage: python3 -I summarize.py <results dir> | --self-check
       python3 -I summarize.py --holds <search-load json> <rate> <p99 ms>: exit 0 if the run
       holds, else 1 with why (run.sh's sweep)"""
import json
import sys
import tempfile
from pathlib import Path


def params(d):
    lines = (d / "params.env").read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if "=" in line)


def search_turns(p, spec):
    """A Node's engine search turns and why: SEARCH_TURNS, else the Engine's 50% of its cores."""
    if int(p.get("SEARCH_TURNS", "0")):
        return f"{p['SEARCH_TURNS']} (SEARCH_TURNS)"
    return f"{max(2, cores(spec) // 2)} (50% of cores, at least 2)"


def cores(spec):
    """Cores in a taskset list, e.g. 0-2,5 is 4."""
    n = 0
    for part in spec.split(","):
        lo, _, hi = part.partition("-")
        n += int(hi) - int(lo) + 1 if hi else 1
    return n


def cpu(path):
    """Label -> (epoch seconds, [CPU seconds of each column]); {} without the file."""
    if not path.exists():
        return {}
    out = {}
    for line in path.read_text().splitlines():
        label, t, *each = line.split()
        out[label] = (float(t), [float(c) for c in each])
    return out


def holds(s, rate, p99_ms):
    """None if search-load's summary `s` of a run at `rate` holds, else why it broke."""
    errors = s["answers_429"] + sum(s["failures"].values())
    if errors:
        return f"{errors} searches refused or failed"
    if s["latency_ms"]["p99"] > p99_ms:
        return f"p99 {s['latency_ms']['p99']:.1f} ms over {p99_ms:g}"
    if s["requests_per_s"] < 0.9 * rate:
        return f"{s['requests_per_s']:.1f} answered a second, under 90% of {rate}"
    return None


def setup(d, modes, rates, p99_ms):
    c, cl = cpu(d / "cpu.txt"), cpu(d / "client.txt")
    since = lambda a, b: (c[b][0] - c[a][0], sum(c[b][1]) - sum(c[a][1]))
    rate = lambda w: (lambda s, u: u / s)(*since(f"{w}-start", f"{w}-end"))
    before, after = rate("idle"), rate("idle-after")
    # Background work left from ingest that stops during the phases is not the searches' cost,
    # and subtracting the higher rate would hide some of theirs.
    idle = min(before, after)

    def phase(label, mode, rate):
        s = json.loads((d / f"{label}.json").read_text())
        seconds, used = since(f"{label}-start", f"{label}-end")
        a, b = c[f"{label}-start"], c[f"{label}-end"]
        client = None
        if f"{label}-end" in cl:
            (t0, [x0]), (t1, [x1]) = cl[f"{label}-start"], cl[f"{label}-end"]
            client = (x1 - x0) / (t1 - t0)
        net = used - idle * seconds
        return {
            "mode": mode, "rate": rate, "requests": s["requests"], "successful": s["successful"],
            "requests_per_s": s["requests_per_s"], "p50_ms": s["latency_ms"]["p50"],
            "p99_ms": s["latency_ms"]["p99"], "answers_429": s["answers_429"],
            "failures": sum(s["failures"].values()), "cpu_s": used, "cpu_net_s": net,
            "seconds": seconds, "cores": used / seconds,
            "node_cores": [(y - x) / seconds for x, y in zip(a[1], b[1])], "client_cores": client,
            "cpu_ms_per_search": 1e3 * net / max(s["requests"], 1),
            "breaks": holds(s, rate, p99_ms) if p99_ms else None,
        }

    phases = {f"{m}-{r}": phase(f"{m}-{r}", m, r) for m in modes for r in rates}
    sweep, saturation = {}, {}
    for mode in modes:
        found = sorted(int(f.stem.rsplit("-", 1)[1]) for f in d.glob(f"sweep-{mode}-*.json"))
        sweep[mode] = [phase(f"sweep-{mode}-{r}", mode, r) for r in found]
        runs = [phases[f"{mode}-{r}"] for r in rates] + sweep[mode]
        held = [x for x in runs if not x["breaks"]]
        broke = next((x for x in sweep[mode] if x["breaks"]), None)
        saturation[mode] = {
            "per_s": max((x["requests_per_s"] for x in held), default=None),
            "broke_at": broke and broke["rate"], "why": broke and broke["breaks"],
        }
    api = json.loads((d / "api.json").read_text())
    ingest = json.loads((d / "ingest.json").read_text()) if (d / "ingest.json").exists() else api
    placement = json.loads((d / "placement.json").read_text())
    bench = next(c for c in placement["collections"] if c["name"] == "bench")
    return {
        "idle_cores": idle,
        "idle_cores_before": before,
        "idle_cores_after": after,
        "docs": api["docs"],
        "ingest_docs_per_s": ingest["ingest"]["closed"]["documents_per_s"],
        "searchable_s": ingest["searchable_seconds"],
        "recall_at_10": api["recall_at_10"],
        "recall_queries": api["recall_queries"],
        "recall_truth": api["recall_truth"],
        "api_failures": ingest["failures"] + (api["failures"] if api is not ingest else []),
        "shard_nodes": [s["placement"] for s in bench["shards"]],
        "built": {x[0]: x[1] for x in rows(d / "built.txt")},
        "phases": phases,
        "sweep": sweep,
        "saturation": saturation,
    }


def rows(path, header=False):
    if not path.exists():
        return []
    lines = [line.split() for line in path.read_text().splitlines()]
    return lines[1:] if header else lines


def compute(d):
    p = params(d)
    modes, rates = p["MODES"].split(), [int(r) for r in p["RATES"].split()]
    p99_ms = float(p.get("SWEEP_P99_MS", "0"))
    one, spread = (setup(d / name, modes, rates, p99_ms) for name in ("one", "spread"))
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
            "projection": projection,
            "rtt_ms": [{"from": r[0], "to": r[1], "min": r[2], "avg": r[3], "max": r[4]}
                       for r in rows(d / "rtt.txt")],
            "moves": [{"shard": int(r[0]), "node": int(r[1]), "seconds": float(r[2]), "kib": int(r[3])}
                      for r in rows(d / "moves.tsv", header=True)],
            "times_s": [(r[0], int(r[1])) for r in rows(d / "times.txt")]}


def render(r):
    p, one, spread, n = r["params"], r["one"], r["spread"], r["nodes"]
    hosts = bool(p.get("HOSTS"))
    f = lambda x, k=1: "-" if x is None else f"{x:.{k}f}"
    rec = lambda s: f"{f(s['recall_at_10'], 4)} over {s['recall_queries']} queries ({s['recall_truth']})"
    if None in (one["recall_at_10"], spread["recall_at_10"]):
        verdict = "not compared: a setup has no recall (no truth for the documents stored)"
    else:
        diff = spread["recall_at_10"] - one["recall_at_10"]
        hits = round(diff * 10 * one["recall_queries"])
        verdict = "equal" if hits == 0 else (
            f"spread - one: {diff:+.4f}, {hits:+d} of {10 * one['recall_queries']} neighbours " + (
                "(the same Segments and Codebook, moved: the difference is the rounds')" if hosts else
                "(each setup builds its own Segments and Codebook, so the ANN's approximation differs)"))
    idle = lambda s: f"{f(s['idle_cores_before'], 3)} before / {f(s['idle_cores_after'], 3)} after"
    turns = lambda spec: search_turns(p, spec)
    if hosts:
        rtt = r["rtt_ms"]
        to = ", ".join(f"{x['to']} {x['avg']}" for x in rtt if x["from"] == "client")
        between = [float(x["avg"]) for x in rtt if x["from"] != "client" and x["avg"] != "-"]
        built = lambda s: ", ".join(f"{k.removesuffix('_s')} {v} s" for k, v in s["built"].items())
        moves = ", ".join(f"Shard {m['shard']} to node{m['node']} in {f(m['seconds'])} s "
                          f"({f(m['kib'] / 1048576, 2)} GiB, {f(m['kib'] / 1024 / m['seconds'], 0)} MiB/s)"
                          for m in r["moves"])
        head = [
            f"# Spread-search bar: one Node against {n} Nodes on {n} hosts (thoth-ng-yyyx.66)",
            "",
            f"- {one['docs']:,} documents of `{p['SET']}` ({p['DIMS']} dims), {n} Shards, commit {p['COMMIT']}",
            f"- {n} hosts, one Node each: cores per Node {p['SPREAD_CORES']}, pinned {p['PINNED']}; one Shard "
            f"per Node spread: {'yes' if r['one_shard_per_node'] else 'NO'}; every Node: read caches "
            f"{p['MEM_SCALE']}x the engine defaults, engine search turns {turns(p['ONE_CORES'])}, "
            f"max_searches_in_flight {p['IN_FLIGHT']}; Moves at "
            f"{p['MOVE_BPS'] or 'the Server default, 64Mi'} bytes a second",
            f"- client: {p['CLIENT_CORES']} cores, load generator {p['LOAD_CORES'] or 'not pinned'}; RTT ms "
            f"(ping avg): client to {to}; between Nodes "
            + (f"{min(between):.3f} to {max(between):.3f}" if between else "-"),
            f"- one ingest, through node1 alone (closed loop): {f(one['ingest_docs_per_s'], 0)} docs/s, "
            f"searchable after {f(one['searchable_s'])} s; built (waits): one {built(one)}; spread {built(spread)}",
            f"- Moves, one at a time, from node1: {moves or 'none'}",
            "- each phase, s: " + ", ".join(f"{k} {v}" for k, v in r["times_s"]),
            f"- recall through node1; searches sent to node1 (one), to every Node in turn (spread); "
            f"{p['DURATION']} per rate, one search a second per user",
            f"- idle Servers, cores before / after the searches, the lower subtracted from each phase: "
            f"one {idle(one)}, spread {idle(spread)}",
        ]
    else:
        head = [
            f"# Spread-search bar: one Node against {n} Nodes, one host (thoth-ng-yyyx.25)",
            "",
            f"- {one['docs']:,} documents of `{p['SET']}` ({p['DIMS']} dims), {n} Shards, commit {p['COMMIT']}",
            f"- one Node: cores {p['ONE_CORES']}; {n} Nodes: cores {p['SPREAD_CORES']} (one Shard per Node: "
            f"{'yes' if r['one_shard_per_node'] else 'NO'}); pinned with taskset: {p['TASKSET']}",
            f"- read caches: each of the {n} Nodes {p['MEM_SCALE']}x the engine defaults, the one Node "
            f"{int(p['MEM_SCALE']) * n}x; engine search turns: one Node "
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
        ]
    out = head + [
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
    if any(one["sweep"].values()) or any(spread["sweep"].values()):
        out += [
            "",
            "## Searches a second at saturation (measured)",
            "",
            f"The sweep: from {p['SWEEP_FROM']}/s, x{p['SWEEP_STEP']} each {p['SWEEP_DURATION']} run, until a "
            f"run breaks: p99 over {p['SWEEP_P99_MS']} ms, a search refused (429) or failed, or under 90% of "
            "the rate answered"
            + (f"; then the gap between the last rate held and the lowest broken halved until it is "
               f"{float(p['SWEEP_BISECT']):.0%} of the rate held or less" if float(p.get("SWEEP_BISECT", 0)) else "")
            + ". Saturation: the most answered a second by a run that holds, the fixed rates "
            f"included. Cores used: each Node's (node1/node2/...), and the client's ({p['CLIENT_CORES']} "
            f"cores; {p.get('CLIENT_CPU', 'host')}).",
            "",
            "| kind | one /s | spread /s | spread / one | one broke at | spread broke at |",
            "|---|---|---|---|---|---|",
        ]
        for mode in one["saturation"]:
            a, b = one["saturation"][mode], spread["saturation"][mode]
            ratio = b["per_s"] / a["per_s"] if a["per_s"] and b["per_s"] else None
            at = lambda s: f"{s['broke_at']}/s ({s['why']})" if s["broke_at"] else "not broken"
            out.append(f"| {mode} | {f(a['per_s'])} | {f(b['per_s'])} | {f(ratio, 2)} | {at(a)} | {at(b)} |")
        out += [
            "",
            "| kind | setup | rate/s | answered/s | p50 ms | p99 ms | 429s / failed | CPU ms/search | cores per Node | client cores |",
            "|---|---|---|---|---|---|---|---|---|---|",
        ]
        for mode in one["sweep"]:
            for name, s in (("one", one), ("spread", spread)):
                for x in s["sweep"][mode]:
                    out.append(
                        f"| {mode} | {name} | {x['rate']} | {f(x['requests_per_s'])} | {f(x['p50_ms'], 2)} | "
                        f"{f(x['p99_ms'], 2)} | {x['answers_429']} / {x['failures']} | "
                        f"{f(x['cpu_ms_per_search'], 2)} | {'/'.join(f(c, 2) for c in x['node_cores'])} | "
                        f"{f(x['client_cores'], 2)} |")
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
    if hosts:
        worse = {m: [a["rate"] for k, a in one["phases"].items() if a["mode"] == m
                     and spread["phases"][k]["p99_ms"] > a["p99_ms"]] for m in one["saturation"]}
        # Unsaturated, one Node's figure is only what the sweep reached: nothing to compare.
        more = {m: (one["saturation"][m]["broke_at"] and one["saturation"][m]["per_s"],
                    spread["saturation"][m]["per_s"]) for m in worse}
        out += [
            "",
            "## The bar (design 2), as measured",
            "",
            "- p99 spread no worse than one Node: " + "; ".join(
                f"{m} " + (f"worse at {', '.join(map(str, w))}/s" if w else "at every rate") for m, w in worse.items()),
            "- more searches a second spread: " + "; ".join(
                f"{m} " + ("yes" if a and b and b > a else "no" if a and b else "not measured, one Node not saturated")
                for m, (a, b) in more.items()),
            f"- recall unchanged: {verdict}",
        ]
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
        assert "search turns: one Node 2 (50% of cores, at least 2), each spread Node 2 (50%" in text, text
        assert search_turns({}, "0-11") == "6 (50% of cores, at least 2)"
        assert search_turns({"SEARCH_TURNS": "4"}, "0-3") == "4 (SEARCH_TURNS)"
        assert "saturation" not in text, text

        # The HOSTS mode: the one setup's ingest.json, the client's CPU, a sweep, RTTs and Moves.
        (d / "params.env").write_text(
            (d / "params.env").read_text().replace("TASKSET=no\n", "")
            + "HOSTS=h1 h2 h3 h4\nPINNED=no no no no\nMOVE_BPS=\nCLIENT_CORES=4\nSWEEP_P99_MS=20\n"
            "SWEEP_FROM=20\nSWEEP_STEP=2\nSWEEP_BISECT=0.05\nSWEEP_DURATION=10s\n")
        (d / "rtt.txt").write_text("client node1 0.1 0.2 0.3\nnode1 node2 0.1 0.4 0.5\nnode1 node3 - - -\n")
        (d / "moves.tsv").write_text("shard\tnode\tseconds\tkib\n2\t2\t10.0\t1048576\n")
        (d / "times.txt").write_text("ingest 100\nmoves 10\n")
        sat = {"one": (25, 9), "spread": (40, 30)}  # rate 40: one answers 25/s, spread p99 30 ms
        for name in ("one", "spread"):
            s = d / name
            (s / "ingest.json").write_text((s / "api.json").read_text())
            cpu, client = (s / "cpu.txt").read_text(), "hybrid-10-start 20 1.0\nhybrid-10-end 30 2.0\n"
            # One Node's sweep bisected: 30/s, between 20 (held) and 40 (broke), held.
            for rate, answered, p99 in ((20, 20, 9), (40, *sat[name])) + (((30, 29, 9),) if name == "one" else ()):
                cpu += f"sweep-hybrid-{rate}-start 60 {' '.join(['0'] * 4 if name == 'spread' else ['0'])}\n"
                cpu += f"sweep-hybrid-{rate}-end 70 {' '.join(['1'] * 4 if name == 'spread' else ['2'])}\n"
                client += f"sweep-hybrid-{rate}-start 60 0\nsweep-hybrid-{rate}-end 70 5\n"
                (s / f"sweep-hybrid-{rate}.json").write_text(json.dumps({
                    "requests": 10 * answered, "successful": 10 * answered, "requests_per_s": answered,
                    "answers_429": 0, "failures": {}, "latency_ms": {"p50": 5, "p99": p99}}))
            (s / "cpu.txt").write_text(cpu)
            (s / "client.txt").write_text(client)
            (s / "built.txt").write_text("stale_indexes_s 5\ncodebook_s 3\nsettle_s 20 0.05\n")
        r = compute(d)
        assert r["one"]["phases"]["hybrid-10"]["client_cores"] == 0.1, r["one"]["phases"]
        assert r["spread"]["sweep"]["hybrid"][1]["node_cores"] == [0.1] * 4, r["spread"]["sweep"]
        assert r["one"]["saturation"]["hybrid"] == {
            "per_s": 29, "broke_at": 40, "why": "25.0 answered a second, under 90% of 40"}, r["one"]
        assert r["spread"]["saturation"]["hybrid"]["why"] == "p99 30.0 ms over 20", r["spread"]
        text = render(r)
        assert "on 4 hosts (thoth-ng-yyyx.66)" in text and "client to node1 0.2; between Nodes 0.400 to 0.400" in text, text
        assert "Shard 2 to node2 in 10.0 s (1.00 GiB, 102 MiB/s)" in text, text
        assert "built (waits): one stale_indexes 5 s, codebook 3 s, settle 20 s;" in text, text
        assert "| hybrid | 29.0 | 20.0 | 0.69 | 40/s (25.0 answered" in text, text
        assert "halved until it is 5% of the rate held or less" in text, text
        assert "| hybrid | spread | 40 | 40.0 | 5.00 | 30.00 | 0 / 0 |" in text, text
        assert "0.10/0.10/0.10/0.10 | 0.50 |" in text, text
        assert "- more searches a second spread: hybrid no" in text and "hybrid at every rate" in text, text
    for run, why in (({"latency_ms": {"p99": 5}, "requests_per_s": 10, "answers_429": 0, "failures": {}}, None),
                     ({"latency_ms": {"p99": 5}, "requests_per_s": 10, "answers_429": 1, "failures": {}}, "1 searches"),
                     ({"latency_ms": {"p99": 50}, "requests_per_s": 10, "answers_429": 0, "failures": {}}, "p99 50.0"),
                     ({"latency_ms": {"p99": 5}, "requests_per_s": 8, "answers_429": 0, "failures": {}}, "8.0 ans")):
        assert (holds(run, 10, 20) or "").startswith(why or ""), (run, holds(run, 10, 20))
    print("self-check ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-check"]:
        self_check()
    elif sys.argv[1:2] == ["--holds"]:
        why = holds(json.loads(Path(sys.argv[2]).read_text()), int(sys.argv[3]), float(sys.argv[4]))
        print(why or "holds")
        sys.exit(1 if why else 0)
    else:
        d = Path(sys.argv[1])
        r = compute(d)
        (d / "summary.json").write_text(json.dumps(r, indent=1))
        print(render(r))
