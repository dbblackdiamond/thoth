#!/usr/bin/env python3
"""thoth-ng-5eyq.15: figures from op-load timelines (--timeline), sampler.py samples and an events
file (JSON lines {"t": Unix seconds, "e": what happened}, as run.sh writes them). Each command
prints one JSON value.

  analyze.py resume EVENTS TIMELINE... [--replica ID8]
      For each event, until the next: per kind (write, get; search: a search without
      allow_stale answered 200, so fresh and complete; search-allow-stale: one with it answered
      200, fresh or not; search-allow-stale-fresh: one with it answered 200 with no Shard stale, a
      200 with one stale counted as "200 stale"), `first_ok_s` (from the event until the first
      answer 200 to a request sent after it, in this window or a later one), `gap_s` (the longest
      time without an answer 200 from the event to the next), `ok`, the other answers by status,
      and `last_fail_s` (when the last request that failed was sent, from the event). With
      --replica, kind `search-own`: searches answered by that Replica (its id's last 8 hex digits)
      for every Shard.
  analyze.py freshness SEARCHES [WRITES] [--events EVENTS]
      Per window (the whole run, or each event to the next): searches, answered 200 fresh,
      flagged stale, refused (by status), the fractions refused and flagged, the Confirmation age
      at view selection (ms) and the Visibility lag: for each Shard part of an answer, the age at
      its send of the oldest write acknowledged before that whose last Seq the part does not
      cover (it covers Seqs through the lower of `indexed_seq` and `visibility_seq`), 0 if none;
      also the lag in Seqs, `committed_seq` less that.
  analyze.py idle SAMPLES [--skip S]
      Per Node, over the samples after the first S seconds: CPU % of one core, RSS and anonymous
      memory (MiB, mean), threads, context switches and storage bytes written a second, Primary
      term rises (elections its Replicas saw), and the host's loopback bytes and packets a second.
  analyze.py cpu SAMPLES --from T0 --to T1
      Per Node and in all, CPU seconds and storage bytes written between the samples nearest T0
      and T1.
  analyze.py amp SAMPLES --from T0 --to T1 --bytes B
      Storage bytes written by each Node and by all between T0 and T1, and per ingested byte (B:
      the request bytes op-load's summary reports as `body_bytes`).
  analyze.py peak SAMPLES [--from T0] [--to T1]
      Peak bytes under each Node's directory, of all together, and the peak rise of the
      filesystem's used bytes over its first sample, with when each peaked.
  analyze.py catchup SAMPLES --node I --at T [--of J,K]
      Seconds from T until Node I applied as many Replication WAL entries as the most of Nodes J,K
      (default: every other Node) had applied at T (summed over Replicas: give a Collection of one
      Shard, or the figure mixes Shards).
  analyze.py probe SAMPLES [--from T0] [--to T1]
      Per Node, the Confirmation age gauges sampled (each set as a probe completes, so about a
      probe's latency, round trip and wait for the heartbeat it rides included): p50, p99, max
      of their per-sample minimum and maximum over the Node's Replicas.
  analyze.py kills RESUME...
      From `resume` outputs (one a round), per kind: `gap_s` after each event named "kill ...",
      in the order given, and their median: the hb step's failover times.
  analyze.py --self-check
"""
import json
import math
import sys


def lines(path):
    with open(path) as f:
        return [json.loads(l) for l in f if l.strip()]


def pct(xs, q):
    """Nearest rank; None without samples."""
    if not xs:
        return None
    xs = sorted(xs)
    return xs[max(0, math.ceil(q * len(xs)) - 1)]


def dist(xs):
    return {"n": len(xs), "p50": pct(xs, 0.5), "p90": pct(xs, 0.9), "p99": pct(xs, 0.99),
            "max": max(xs) if xs else None}


def opts(argv, names):
    """Flags `--name value` among argv, the rest positional."""
    found, rest, i = {}, [], 0
    while i < len(argv):
        if argv[i].startswith("--") and argv[i][2:] in names:
            found[argv[i][2:]] = argv[i + 1]
            i += 2
        else:
            rest.append(argv[i])
            i += 1
    return found, rest


def windows(events, start, end):
    """[(label, from, to)]: each event until the next, or the whole run without events."""
    if not events:
        return [("run", start, end)]
    events = sorted(events, key=lambda e: e["t"])
    out = [("before " + events[0]["e"], start, events[0]["t"])]
    for a, b in zip(events, events[1:] + [None]):
        out.append((a["e"], a["t"], b["t"] if b else end))
    return out


def kind_of(r, replica=None):
    """The kinds request r counts as, and whether it counts as answered for each."""
    if r["k"] != "search":
        return [(r["k"], r["st"] == "200")]
    ok = r["st"] == "200"
    stale = ok and bool(r.get("fo"))
    if r.get("as"):
        # Sent with `allow_stale`: answered, fresh or flagged; and answered fresh.
        return [("search-allow-stale", ok), ("search-allow-stale-fresh", ok and not stale)]
    out = [("search", ok and not stale)]
    if replica:
        own = ok and not stale and all(p[1] == replica for p in r.get("f", []))
        out.append(("search-own", own))
    return out


def resume(events, requests, replica=None):
    if not requests:
        return []
    start = min(r["t0"] for r in requests)
    end = max(r["t1"] for r in requests)
    out = []
    for label, t0, t1 in windows(events, start, end):
        if label.startswith("before "):
            continue
        by = {}
        for r in requests:
            for kind, ok in kind_of(r, replica):
                by.setdefault(kind, []).append((r, ok))
        for kind, rs in sorted(by.items()):
            sent = [(r, ok) for r, ok in rs if t0 <= r["t0"] < t1]
            answered = sorted(r["t1"] for r, ok in rs if ok and t0 <= r["t1"] < t1)
            # Sent after the event, before the next or not: a resume can outlast its window.
            firsts = [r["t1"] for r, ok in rs if ok and r["t0"] >= t0]
            # Up to the last answer, or past it to when a request sent after it failed.
            last = answered[-1] if answered else t0
            failed_after = [min(r["t1"], t1) for r, ok in sent if not ok and r["t0"] >= last]
            points = [t0] + answered + ([max(failed_after)] if failed_after else [])
            gaps = [b - a for a, b in zip(points, points[1:])]
            fails = {}
            for r, ok in sent:
                if not ok:
                    key = r["st"] if r["st"] != "200" else "200 stale"
                    fails[key] = fails.get(key, 0) + 1
            last_fail = max((r["t0"] for r, ok in sent if not ok), default=None)
            out.append({
                "event": label, "t": t0, "kind": kind, "window_s": round(t1 - t0, 3),
                "first_ok_s": round(min(firsts) - t0, 3) if firsts else None,
                "gap_s": round(max(gaps), 3) if gaps else None,
                "ok": len([1 for _, ok in sent if ok]), "failed": fails,
                "last_fail_s": round(last_fail - t0, 3) if last_fail is not None else None,
            })
    return out


def visibility(searches, writes):
    """Per search answered 200: [(t0, lag_s, lag_seqs, fresh)], one per Shard part."""
    acked = {}
    for w in writes:
        if w["st"] == "200":
            for shard, _, last in w.get("seq", []):
                acked.setdefault(shard, []).append((w["t1"], last))
    for v in acked.values():
        v.sort()
    out = []
    for s in searches:
        if s["st"] != "200":
            continue
        stale = {f[0]: f for f in s.get("fo", [])}
        for shard, _, committed, indexed, vis, _ in s.get("f", []):
            covered = min(indexed, vis)
            if shard in stale and len(stale[shard]) >= 6:
                covered = min(stale[shard][4], stale[shard][5])
            oldest = next((t for t, last in acked.get(shard, []) if t < s["t0"] and last > covered), None)
            lag = s["t0"] - oldest if oldest is not None else 0.0
            out.append((s["t0"], lag, max(0, committed - covered), shard not in stale))
    return out


def freshness(searches, writes, events):
    if not searches:
        return []
    start = min(r["t0"] for r in searches)
    end = max(r["t1"] for r in searches)
    parts = visibility(searches, writes)
    out = []
    for label, t0, t1 in windows(events, start, end):
        rs = [r for r in searches if t0 <= r["t0"] < t1]
        if not rs:
            continue
        ok = [r for r in rs if r["st"] == "200"]
        flagged = [r for r in ok if r.get("fo")]
        refused = {}
        for r in rs:
            if r["st"] != "200":
                refused[r["st"]] = refused.get(r["st"], 0) + 1
        ages = [p[5] for r in ok for p in r.get("f", [])
                if p[5] is not None and p[0] not in {f[0] for f in r.get("fo", [])}]
        mine = [p for p in parts if t0 <= p[0] < t1]
        out.append({
            "window": label, "from": t0, "seconds": round(t1 - t0, 3), "searches": len(rs),
            "fresh": len(ok) - len(flagged), "flagged": len(flagged), "refused": refused,
            "refused_fraction": round(sum(refused.values()) / len(rs), 4),
            "flagged_fraction": round(len(flagged) / len(rs), 4),
            "confirmation_age_ms": dist(ages),
            "visibility_lag_s": dist([round(p[1], 3) for p in mine]) if writes else None,
            "visibility_lag_seqs": dist([p[2] for p in mine]),
        })
    return out


def node_series(samples, i):
    return [(s["t"], s["n"][i]) for s in samples if i in s["n"]]


def delta(series, key):
    """The rise of a counter over series, summed over each run of one PID, so a restart, which
    starts the counter again, adds no negative step (what a Node did between its last sample
    and its end is lost). None if no sample has it: not measured (macOS has no write_bytes)."""
    total, prev, seen = 0, None, False
    for _, n in series:
        v = n.get(key)
        if v is None or not n.get("pid"):
            prev = None
            continue
        seen = True
        if prev is not None and prev[0] == n["pid"]:
            total += v - prev[1]
        prev = (n["pid"], v)
    return total if seen else None


def total(values):
    """The sum, or None if any is None (not measured)."""
    values = list(values)
    return None if any(v is None for v in values) else sum(values)


def window_samples(samples, t0=None, t1=None):
    return [s for s in samples if (t0 is None or s["t"] >= t0 - 1e-6) and (t1 is None or s["t"] <= t1 + 1e-6)]


def nodes(samples):
    return sorted({i for s in samples for i in s["n"]}, key=int)


def idle(samples, skip):
    if not samples:
        return {}
    t0 = samples[0]["t"] + skip
    ss = window_samples(samples, t0)
    if len(ss) < 2:
        return {"error": "fewer than two samples after the skip"}
    secs = ss[-1]["t"] - ss[0]["t"]
    out = {"seconds": round(secs, 1), "nodes": {}}
    for i in nodes(ss):
        series = node_series(ss, i)
        up = [n for _, n in series if n.get("pid")]
        mean = lambda k: (sum(n[k] for n in up if n.get(k) is not None) / max(1, len([n for n in up if n.get(k) is not None]))) if up else None
        with_m = [n["m"] for _, n in series if n.get("m")]
        terms = (with_m[-1]["terms"] - with_m[0]["terms"]) if len(with_m) >= 2 else None
        rate = lambda k: round(delta(series, k) / secs, 3) if any(n.get(k) is not None for n in up) else None
        out["nodes"][i] = {
            "cpu_pct": round(100 * delta(series, "cpu_s") / secs, 3) if up else None,
            "rss_mib": round(mean("rss_kb") / 1024, 1) if up else None,
            "anon_mib": round(mean("anon_kb") / 1024, 1) if up and any(n.get("anon_kb") is not None for n in up) else None,
            "threads": up[-1].get("threads") if up else None,
            "fds": up[-1].get("fds") if up else None,
            "ctx_per_s": rate("ctx"),
            "write_bytes_per_s": rate("write_bytes"),
            "replicas": with_m[-1]["replicas"] if with_m else None,
            "primary": with_m[-1]["primary"] if with_m else None,
            "term_rises": terms,
        }
    lo = [s["lo"] for s in ss if s.get("lo")]
    if len(lo) >= 2:
        out["loopback"] = {"bytes_per_s": round((lo[-1][0] - lo[0][0]) / secs, 1),
                           "packets_per_s": round((lo[-1][1] - lo[0][1]) / secs, 1)}
    else:
        out["loopback"] = None
    return out


def cpu(samples, t0, t1):
    ss = window_samples(samples, t0, t1)
    out = {"seconds": round(ss[-1]["t"] - ss[0]["t"], 3) if len(ss) >= 2 else 0, "nodes": {}}
    for i in nodes(ss):
        series = node_series(ss, i)
        out["nodes"][i] = {"cpu_s": round(delta(series, "cpu_s") or 0, 3),
                           "write_bytes": delta(series, "write_bytes")}
    out["cpu_s"] = round(sum(n["cpu_s"] for n in out["nodes"].values()), 3)
    out["write_bytes"] = total(n["write_bytes"] for n in out["nodes"].values())
    lo = [s["lo"] for s in ss if s.get("lo")]
    out["loopback_bytes"] = lo[-1][0] - lo[0][0] if len(lo) >= 2 else None
    return out


def amp(samples, t0, t1, ingested):
    c = cpu(samples, t0, t1)
    return {"seconds": c["seconds"], "ingested_bytes": ingested,
            "nodes": {i: {"write_bytes": n["write_bytes"],
                          "per_ingested_byte": ratio(n["write_bytes"], ingested)}
                      for i, n in c["nodes"].items()},
            "write_bytes": c["write_bytes"],
            "per_ingested_byte": ratio(c["write_bytes"], ingested)}


def ratio(a, b):
    return round(a / b, 3) if a is not None and b else None


def peak(samples, t0=None, t1=None):
    ss = window_samples(samples, t0, t1)
    out = {"nodes": {}}
    for i in nodes(ss):
        du = [(n["du"], t) for t, n in node_series(ss, i) if n.get("du") is not None]
        if du:
            m = max(du)
            out["nodes"][i] = {"peak_bytes": m[0], "at": m[1], "first_bytes": du[0][0]}
    totals = [(sum(n.get("du") or 0 for n in s["n"].values()), s["t"]) for s in ss]
    if totals:
        m = max(totals)
        out["all"] = {"peak_bytes": m[0], "at": m[1], "first_bytes": totals[0][0]}
    fs = [(s["fs_used"], s["t"]) for s in ss if s.get("fs_used") is not None]
    if fs:
        m = max(fs)
        out["fs_used_rise"] = {"peak_bytes": m[0] - fs[0][0], "at": m[1]}
    return out


def catchup(samples, node, at, of=None):
    before = [s for s in samples if s["t"] <= at]
    if not before:
        return {"error": "no sample at or before --at"}
    ref = before[-1]
    others = of or [i for i in ref["n"] if i != node]
    applied = [ref["n"][i]["m"]["applied"] for i in others if ref["n"].get(i, {}).get("m")]
    if not applied:
        return {"error": "no metrics of the other Nodes at --at"}
    target = max(applied)
    for s in samples:
        if s["t"] >= at:
            m = s["n"].get(node, {}).get("m")
            if m and m["applied"] is not None and m["applied"] >= target:
                return {"target_entries": target, "seconds": round(s["t"] - at, 3), "at": s["t"]}
    return {"target_entries": target, "seconds": None}


def probe(samples, t0=None, t1=None):
    ss = window_samples(samples, t0, t1)
    out = {}
    for i in nodes(ss):
        ms = [n["m"] for _, n in node_series(ss, i) if n.get("m") and n["m"].get("age_min") is not None]
        if ms:
            out[i] = {"min_s": dist([m["age_min"] for m in ms]), "max_s": dist([m["age_max"] for m in ms]),
                      "primary": ms[-1].get("primary")}
    return out


def self_check():
    t = 1000.0
    req = lambda k, t0, t1, st="200", **kw: {"k": k, "t0": t0, "t1": t1, "st": st, **kw}
    events = [{"t": t + 10, "e": "kill 2"}, {"t": t + 30, "e": "restart 2"}]
    rs = [req("write", t + i, t + i + 0.1) for i in range(10)]
    rs += [req("write", t + 10 + i, t + 10 + i + 30, "503") for i in range(5)]  # hung, then 503
    rs += [req("write", t + 15 + i, t + 15 + i + 0.2) for i in range(10)]
    rs += [req("search", t + 12, t + 12.1, f=[[1, "aaaa", 5, 5, 5, 900]], fo=[]),
           req("search", t + 13, t + 13.1, f=[[1, "bbbb", 5, 4, 4, None]], fo=[[1, "bbbb", None, 5, 4, 4]], **{"as": True}),
           req("search", t + 14, t + 41, "503", **{"as": True})]
    out = {(o["event"], o["kind"]): o for o in resume(events, rs, "aaaa")}
    w = out[("kill 2", "write")]
    assert (w["first_ok_s"], w["ok"], w["failed"], w["last_fail_s"]) == (5.2, 10, {"503": 5}, 4.0), w
    assert w["gap_s"] == 5.2, w
    assert out[("kill 2", "search")]["ok"] == 1 and out[("kill 2", "search-own")]["ok"] == 1
    stale, fresh = out[("kill 2", "search-allow-stale")], out[("kill 2", "search-allow-stale-fresh")]
    assert (stale["ok"], stale["failed"], fresh["ok"]) == (1, {"503": 1}, 0), (stale, fresh)

    writes = [req("write", t, t + 1, seq=[[1, 1, 3]]), req("write", t + 1, t + 2, seq=[[1, 4, 6]])]
    searches = [req("search", t + 5, t + 5.1, f=[[1, "a", 6, 3, 6, 100]], fo=[]),
                req("search", t + 6, t + 6.1, f=[[1, "a", 6, 6, 6, 200]], fo=[]),
                req("search", t + 7, t + 34, "503")]
    f = freshness(searches, writes, [])[0]
    assert (f["fresh"], f["refused"], f["refused_fraction"]) == (2, {"503": 1}, 0.3333), f
    assert f["confirmation_age_ms"]["max"] == 200, f
    assert f["visibility_lag_s"]["max"] == 3.0 and f["visibility_lag_s"]["p50"] == 0.0, f
    assert f["visibility_lag_seqs"]["max"] == 3, f

    node = lambda pid, cpu_s, wb, **kw: {"pid": pid, "cpu_s": cpu_s, "rss_kb": 2048, "write_bytes": wb, **kw}
    samples = [
        {"t": t, "lo": [0, 0], "fs_used": 100, "n": {"1": node(7, 1.0, 0, du=10, m={"terms": 3, "replicas": 1, "primary": 1, "applied": 5, "age_min": 0.9, "age_max": 1.0}),
                                                   "2": node(8, 2.0, 0, du=10, m={"terms": 3, "replicas": 1, "primary": 0, "applied": 2})}},
        {"t": t + 10, "lo": [1000, 10], "fs_used": 400, "n": {"1": node(7, 2.0, 500, du=50, m={"terms": 4, "replicas": 1, "primary": 1, "applied": 9, "age_min": 0.8, "age_max": 1.2}),
                                                            "2": node(9, 0.5, 100, du=30)}},
        {"t": t + 20, "lo": [3000, 30], "fs_used": 200, "n": {"1": node(7, 3.0, 1500, du=20),
                                                            "2": node(9, 1.0, 300, du=20, m={"terms": 4, "replicas": 1, "primary": 0, "applied": 5})}},
    ]
    i = idle(samples, 0)
    assert i["nodes"]["1"]["cpu_pct"] == 10.0 and i["nodes"]["1"]["term_rises"] == 1, i
    # Node 2 restarted (PID 8, then 9): only the run of PID 9 counts.
    assert i["nodes"]["2"]["cpu_pct"] == 2.5 and i["loopback"]["bytes_per_s"] == 150.0, i
    a = amp(samples, t, t + 20, 1000)
    assert (a["write_bytes"], a["per_ingested_byte"]) == (1700, 1.7), a
    p = peak(samples)
    assert p["nodes"]["1"]["peak_bytes"] == 50 and p["all"]["peak_bytes"] == 80 and p["fs_used_rise"]["peak_bytes"] == 300, p
    c = catchup(samples, "2", t)
    assert c == {"target_entries": 5, "seconds": 20.0, "at": t + 20}, c
    pr = probe(samples)
    assert pr["1"]["max_s"]["max"] == 1.2 and "2" not in pr, pr
    k = kills([[{"event": "kill 1", "kind": "write", "gap_s": 7.0}, {"event": "restart 1", "kind": "write", "gap_s": 1.0}],
               [{"event": "kill 2", "kind": "write", "gap_s": 9.0}], [{"event": "kill 3", "kind": "write", "gap_s": 8.0}]])
    assert k == {"write": {"gap_s": [7.0, 9.0, 8.0], "median": 8.0}}, k
    print("analyze.py: self-check passed")


def kills(rounds):
    out = {}
    for windows in rounds:
        for w in windows:
            if w["event"].startswith("kill"):
                out.setdefault(w["kind"], {"gap_s": []})["gap_s"].append(w["gap_s"])
    for v in out.values():
        gaps = sorted(g for g in v["gap_s"] if g is not None)
        v["median"] = gaps[len(gaps) // 2] if gaps else None
    return out


def main(argv):
    cmd, rest = argv[0], argv[1:]
    o, pos = opts(rest, {"replica", "events", "skip", "from", "to", "bytes", "node", "at", "of"})
    f = lambda k: float(o[k]) if k in o else None
    if cmd == "resume":
        events, reqs = lines(pos[0]), [r for p in pos[1:] for r in lines(p)]
        out = resume(events, reqs, o.get("replica"))
    elif cmd == "freshness":
        searches = lines(pos[0])
        writes = lines(pos[1]) if len(pos) > 1 else []
        out = freshness(searches, writes, lines(o["events"]) if "events" in o else [])
    elif cmd == "idle":
        out = idle(lines(pos[0]), f("skip") or 0)
    elif cmd == "cpu":
        out = cpu(lines(pos[0]), f("from"), f("to"))
    elif cmd == "amp":
        out = amp(lines(pos[0]), f("from"), f("to"), int(o["bytes"]))
    elif cmd == "peak":
        out = peak(lines(pos[0]), f("from"), f("to"))
    elif cmd == "catchup":
        out = catchup(lines(pos[0]), o["node"], f("at"), o["of"].split(",") if "of" in o else None)
    elif cmd == "probe":
        out = probe(lines(pos[0]), f("from"), f("to"))
    elif cmd == "kills":
        out = kills([json.load(open(p)) for p in pos])
    else:
        sys.exit(__doc__)
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-check"]:
        self_check()
    elif len(sys.argv) < 3:
        sys.exit(__doc__)
    else:
        main(sys.argv[1:])
