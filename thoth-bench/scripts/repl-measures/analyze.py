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
      time without an answer 200 from the event to the next), `censored` (that gap runs to the
      window's end with a request still unanswered: the outage lasted longer, report "> gap_s"),
      `ok`, the other answers by status, and `last_fail_s` (when the last request that failed was
      sent, from the event). With --replica, kind `search-own`: searches answered by that Replica
      (its id's last 8 hex digits) for every Shard.
  analyze.py freshness SEARCHES [WRITES] [--events EVENTS]
      Per window (the whole run, or each event to the next): searches, answered 200 fresh,
      flagged stale, refused (by status), the fractions refused and flagged, the Confirmation age
      at view selection (ms) and the Visibility lag: for each Shard part of an answer, the age at
      its send of the oldest write acknowledged before that whose last Seq the part does not
      cover (it covers Seqs through the lower of `indexed_seq` and `visibility_seq`), 0 if none;
      also the lag in Seqs, `committed_seq` less that.
  analyze.py idle SAMPLES [--skip S] [--per-group R]
      Per Node, over the samples after the first S seconds: CPU % of one core, RSS and anonymous
      memory (MiB, mean), threads, context switches and bytes dirtied a second, its Replicas'
      summed term rise (not elections); with R, `elections` as below; and the host's loopback
      bytes and packets a second.
  analyze.py elections SAMPLES --per-group R [--from T0] [--to T1]
      Terms entered per Replication group (R: the Replicas a group holds) between the first and
      last sample with every Node's metrics; flagged if a Node restarted or its Replicas changed.
  analyze.py cpu SAMPLES --from T0 --to T1
      Per Node and in all, CPU seconds and bytes dirtied (/proc/PID/io write_bytes) from the last
      sample at or before T0 to the last at or before T1 (a process started inside counts from
      0), and `disk_bytes`: bytes written to W's block device, every process's (Linux).
  analyze.py amp SAMPLES --from T0 --to T1 --bytes B
      As cpu, per ingested byte (B: the request bodies op-load sent, `body_bytes`: JSON with
      base64 f16 vectors, not the bytes stored).
  analyze.py rate SAMPLES [--last 10]
      Bytes the Nodes dirtied a second over the last seconds of samples (an integer; null where
      not measured): whether their writing settled.
  analyze.py latency TIMELINE [--skip 5]
      Answers 200's latency (ms, with n) after the run's first S seconds.
  analyze.py peak SAMPLES [--from T0] [--to T1]
      Each Node's directory bytes on the samples that carry them (sampler.py --du: the first and
      the last), all together, and the peak rise of the filesystem's used bytes over its first
      sample, with when each peaked.
  analyze.py staged STAGED
      From sampler.py --staged: peak bytes of the staged Shard snapshots, peak rise of the
      filesystem's used bytes, with when, and the longest step between two lines.
  analyze.py catchup SAMPLES --node I --at T [--of J,K]
      Seconds from T until Node I applied as many Replication WAL entries as the most of Nodes J,K
      (default: every other Node) had applied at T (summed over Replicas: give a Collection of one
      Shard, or the figure mixes Shards).
  analyze.py probe SAMPLES [--from T0] [--to T1 | --events EVENTS]
      Per Node (per event window with --events), the Confirmation age gauges sampled: p50, p99,
      max of their per-sample minimum and maximum over the Node's Replicas, and `none_held`.
      Each is set after a probe to the age of the youngest Confirmation held: about a probe's
      latency (round trip, the heartbeat it rides, the wait until applied) while probes
      succeed; the time since the last success while they fail.
  analyze.py kills RESUME...
      From `resume` outputs (one a round), per kind: `gap_s` and `censored` after each event
      named "kill ...", in the order given, and the median gap: the hb step's failover times.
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
            # Up to the last answer, or past it to when a request sent after it failed, or to the
            # window's end if one sent after it was still unanswered then: censored, longer.
            last = answered[-1] if answered else t0
            unresolved = [min(r["t1"], t1) for r, ok in sent if r["t0"] >= last and (not ok or r["t1"] >= t1)]
            points = [t0] + answered + ([max(unresolved)] if unresolved else [])
            gaps = [b - a for a, b in zip(points, points[1:])]
            censored = bool(unresolved) and max(unresolved) >= t1 - 1e-9 and gaps[-1] >= max(gaps)
            fails = {}
            for r, ok in sent:
                if not ok:
                    key = r["st"] if r["st"] != "200" else "200 stale"
                    fails[key] = fails.get(key, 0) + 1
            last_fail = max((r["t0"] for r, ok in sent if not ok), default=None)
            out.append({
                "event": label, "t": t0, "kind": kind, "window_s": round(t1 - t0, 3),
                "first_ok_s": round(min(firsts) - t0, 3) if firsts else None,
                "gap_s": round(max(gaps), 3) if gaps else None, "censored": censored,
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
    """The rise of a per-process counter over series, summed over each run of one PID. A PID
    first seen after the series' first sample started inside it, so counts from 0 (a process's
    counters start at 0); what a Node did between its last sample and its end is lost. None if
    no sample has it: not measured (macOS has no write_bytes)."""
    total, prev, seen, later = 0, None, False, False
    for _, n in series:
        v = n.get(key)
        if v is None or not n.get("pid"):
            prev, later = None, True
            continue
        seen = True
        if prev is not None and prev[0] == n["pid"]:
            total += v - prev[1]
        elif later:
            total += v
        prev, later = (n["pid"], v), True
    return total if seen else None


def host_delta(samples, key):
    """The rise of a host counter (dw) over samples; None if not measured."""
    vs = [s[key] for s in samples if s.get(key) is not None]
    return vs[-1] - vs[0] if len(vs) >= 2 else None


def with_baseline(samples, t0, t1):
    """The samples from the last one at or before t0 (the counters' baseline) through t1."""
    before = [s for s in samples if s["t"] <= t0 + 1e-6] if t0 is not None else []
    start = before[-1]["t"] if before else t0
    return window_samples(samples, start, t1)


def total(values):
    """The sum, or None if any is None (not measured)."""
    values = list(values)
    return None if any(v is None for v in values) else sum(values)


def window_samples(samples, t0=None, t1=None):
    return [s for s in samples if (t0 is None or s["t"] >= t0 - 1e-6) and (t1 is None or s["t"] <= t1 + 1e-6)]


def nodes(samples):
    return sorted({i for s in samples for i in s["n"]}, key=int)


def idle(samples, skip, per_group=None):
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
            "term_rise": terms,  # its Replicas' terms summed: not elections (see `elections`)
        }
    out["elections"] = elections(ss, per_group) if per_group else None
    lo = [s["lo"] for s in ss if s.get("lo")]
    if len(lo) >= 2:
        out["loopback"] = {"bytes_per_s": round((lo[-1][0] - lo[0][0]) / secs, 1),
                           "packets_per_s": round((lo[-1][1] - lo[0][1]) / secs, 1)}
    else:
        out["loopback"] = None
    return out


def cpu(samples, t0, t1):
    ss = with_baseline(samples, t0, t1)
    out = {"seconds": round(ss[-1]["t"] - ss[0]["t"], 3) if len(ss) >= 2 else 0, "nodes": {}}
    for i in nodes(ss):
        series = node_series(ss, i)
        out["nodes"][i] = {"cpu_s": round(delta(series, "cpu_s") or 0, 3),
                           "write_bytes": delta(series, "write_bytes")}
    out["cpu_s"] = round(sum(n["cpu_s"] for n in out["nodes"].values()), 3)
    out["write_bytes"] = total(n["write_bytes"] for n in out["nodes"].values())
    out["disk_bytes"] = host_delta(ss, "dw")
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
            "per_ingested_byte": ratio(c["write_bytes"], ingested),
            "disk_bytes": c["disk_bytes"],
            "disk_per_ingested_byte": ratio(c["disk_bytes"], ingested)}


def rate(samples, last):
    """Bytes the Nodes dirtied a second over the last `last` seconds of samples, an integer;
    None if not measured."""
    if not samples:
        return None
    ss = window_samples(samples, samples[-1]["t"] - last)
    if len(ss) < 2:
        return None
    w = total(delta(node_series(ss, i), "write_bytes") for i in nodes(ss))
    return None if w is None else int(w / (ss[-1]["t"] - ss[0]["t"]))


def latency(requests, skip):
    """Answers 200's latency (ms) after the first `skip` seconds of a run (its warm-up)."""
    if not requests:
        return {}
    start = min(r["t0"] for r in requests) + skip
    ok = [round((r["t1"] - r["t0"]) * 1000, 3) for r in requests if r["st"] == "200" and r["t0"] >= start]
    return {"skip_s": skip, "latency_ms": dist(ok)}


def elections(samples, per_group, t0=None, t1=None):
    """Terms entered per Replication group: the rise of every Replica's term summed over the
    Nodes, divided by the Replicas a group holds (`per_group`: an election raises each one's
    term by one; one that fails and the next count as two). Counted only over samples with every
    Node's metrics, from the first in which each Node runs the PID and holds the Replicas it
    does at the last sample, and every group has its Primary Replica, to the last: a restart or
    a Replica added or removed moves the sum without an election, so the span before is left
    out, and said (`left_out_s`, `flagged`)."""
    full = [s for s in window_samples(samples, t0, t1)
            if s["n"] and all(n.get("m") and n["m"].get("terms") is not None for n in s["n"].values())]
    if len(full) < 2:
        return {"terms_entered": None, "why": "fewer than two samples with every Node's metrics"}
    b = full[-1]
    key = lambda s: {i: (n["pid"], n["m"]["replicas"]) for i, n in s["n"].items()}
    replicas = sum(b["n"][i]["m"]["replicas"] or 0 for i in b["n"])
    groups = replicas / per_group if per_group else 0
    if not groups:
        return {"terms_entered": None, "why": "no Replication group"}
    changed = [k for k, s in enumerate(full) if key(s) != key(b)]
    led = [s for s in full[changed[-1] + 1 if changed else 0:]
           if sum(n["m"].get("primary") or 0 for n in s["n"].values()) >= groups]
    if len(led) < 2 or led[0] is b:
        return {"terms_entered": None, "why": "Nodes or Replicas changed, or a group unled, until the last sample"}
    a = led[0]
    rise = sum(b["n"][i]["m"]["terms"] - a["n"][i]["m"]["terms"] for i in a["n"])
    left_out = round(a["t"] - full[0]["t"], 3)
    return {"from": a["t"], "seconds": round(b["t"] - a["t"], 3), "left_out_s": left_out,
            "term_rise": rise, "replicas": replicas, "groups": groups,
            "terms_entered": round(rise / per_group, 2), "per_group": round(rise / per_group / groups, 4),
            "flagged": f"the first {left_out} s left out: a Node restarted, Replicas changed or a group had no Primary Replica" if left_out else None}


def staged(rows):
    """From sampler.py --staged: the peak of the staged Shard snapshots' bytes, and the peak
    rise of the filesystem's used bytes over the first line, with when; and the longest time
    between two lines (the loop's pace)."""
    if not rows:
        return {}
    s = max(rows, key=lambda r: r["staged"])
    f = max(rows, key=lambda r: r["fs_used"])
    return {"lines": len(rows), "seconds": round(rows[-1]["t"] - rows[0]["t"], 3),
            "staged_peak_bytes": s["staged"], "staged_peak_at": s["t"],
            "fs_used_first": rows[0]["fs_used"], "fs_used_rise_peak_bytes": f["fs_used"] - rows[0]["fs_used"],
            "fs_used_rise_peak_at": f["t"],
            "longest_step_s": round(max((b["t"] - a["t"] for a, b in zip(rows, rows[1:])), default=0), 3)}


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
                t = m.get("t", s["t"])
                return {"target_entries": target, "seconds": round(t - at, 3), "at": t}
    return {"target_entries": target, "seconds": None}


def probe(samples, t0=None, t1=None):
    ss = window_samples(samples, t0, t1)
    out = {}
    for i in nodes(ss):
        ms = [n["m"] for _, n in node_series(ss, i) if n.get("m") and n["m"].get("age_min") is not None]
        if ms:
            out[i] = {"min_s": dist([m["age_min"] for m in ms]), "max_s": dist([m["age_max"] for m in ms]),
                      "primary": ms[-1].get("primary"), "none_held": max(m.get("age_inf") or 0 for m in ms)}
    return out


def probe_by_event(samples, events):
    if not samples:
        return []
    out = [{"window": label, "from": t0, "nodes": probe(samples, t0, t1)}
           for label, t0, t1 in windows(events, samples[0]["t"], samples[-1]["t"])]
    return [w for w in out if w["nodes"]]  # a window before the first sample holds none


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
    assert w["gap_s"] == 5.2 and not w["censored"], w
    assert out[("kill 2", "search")]["ok"] == 1 and out[("kill 2", "search-own")]["ok"] == 1
    # Gets hang from the kill until after the next event: the gap runs to the window's end.
    hung = [req("get", t + i, t + i + 0.1) for i in range(10)] + [req("get", t + 10 + i, t + 40) for i in range(20)]
    g = {(o["event"], o["kind"]): o for o in resume(events, hung)}[("kill 2", "get")]
    assert (g["gap_s"], g["censored"], g["first_ok_s"]) == (20.0, True, 30.0), g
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
        {"t": t, "lo": [0, 0], "dw": 0, "fs_used": 100, "n": {"1": node(7, 1.0, 0, du=10, m={"terms": 3, "replicas": 1, "primary": 1, "applied": 5, "age_min": 0.9, "age_max": 1.0}),
                                                   "2": node(8, 2.0, 0, du=10, m={"terms": 3, "replicas": 1, "primary": 0, "applied": 2})}},
        {"t": t + 10, "lo": [1000, 10], "dw": 4096, "fs_used": 400, "n": {"1": node(7, 2.0, 500, du=50, m={"terms": 4, "replicas": 1, "primary": 1, "applied": 9, "age_min": 0.8, "age_max": 1.2}),
                                                            "2": node(9, 0.5, 100, du=30)}},
        {"t": t + 20, "lo": [3000, 30], "dw": 8192, "fs_used": 200, "n": {"1": node(7, 3.0, 1500, du=20),
                                                            "2": node(9, 1.0, 300, du=20, m={"terms": 4, "replicas": 1, "primary": 0, "applied": 5})}},
    ]
    i = idle(samples, 0)
    assert i["nodes"]["1"]["cpu_pct"] == 10.0 and i["nodes"]["1"]["term_rise"] == 1, i
    # Node 2 restarted (PID 8, then 9): PID 9 started inside the window, so counts from 0; what
    # PID 8 did after its last sample is lost.
    assert i["nodes"]["2"]["cpu_pct"] == 5.0 and i["loopback"]["bytes_per_s"] == 150.0, i
    a = amp(samples, t, t + 20, 1000)
    assert (a["write_bytes"], a["per_ingested_byte"], a["disk_bytes"]) == (1800, 1.8, 8192), a
    # The baseline is the last sample at or before T0, not the first after it.
    assert cpu(samples, t + 5, t + 20)["nodes"]["1"]["cpu_s"] == 2.0
    assert rate(samples, 10) == 120  # Node 1: 1,000 B, Node 2 (PID 9 throughout): 200 B, in 10 s
    lat = latency([req("get", t + j, t + j + 0.1) for j in range(10)], 5)
    assert lat["latency_ms"]["n"] == 5 and lat["latency_ms"]["max"] == 100.0, lat
    nm = lambda pid, terms, replicas=2: {"pid": pid, "m": {"terms": terms, "replicas": replicas, "primary": replicas // 2}}
    el = [{"t": t, "n": {"1": nm(7, 10), "2": nm(8, 10)}}, {"t": t + 60, "n": {"1": nm(7, 12), "2": nm(8, 12)}}]
    e = elections(el, 2)  # 2 groups of 2 Replicas, one on each Node, each Node leading one
    assert (e["terms_entered"], e["per_group"], e["flagged"]) == (2.0, 1.0, None), e
    # A Collection created after the first sample: its span is left out, and said.
    el.insert(0, {"t": t - 30, "n": {"1": nm(7, 0, 0), "2": nm(8, 0, 0)}})
    e = elections(el, 2)
    assert (e["terms_entered"], e["left_out_s"]) == (2.0, 30.0) and e["flagged"], e
    el[-1]["n"]["2"]["pid"] = 9  # restarted by the last sample: nothing left to count
    assert elections(el, 2)["terms_entered"] is None, elections(el, 2)
    st = staged([{"t": t, "fs_used": 100, "staged": 0}, {"t": t + 0.2, "fs_used": 900, "staged": 700},
                 {"t": t + 0.5, "fs_used": 300, "staged": 0}])
    assert (st["staged_peak_bytes"], st["fs_used_rise_peak_bytes"], st["longest_step_s"]) == (700, 800, 0.3), st
    p = peak(samples)
    assert p["nodes"]["1"]["peak_bytes"] == 50 and p["all"]["peak_bytes"] == 80 and p["fs_used_rise"]["peak_bytes"] == 300, p
    c = catchup(samples, "2", t)
    assert c == {"target_entries": 5, "seconds": 20.0, "at": t + 20}, c
    pr = probe(samples)
    assert pr["1"]["max_s"]["max"] == 1.2 and "2" not in pr, pr
    k = kills([[{"event": "kill 1", "kind": "write", "gap_s": 7.0}, {"event": "restart 1", "kind": "write", "gap_s": 1.0}],
               [{"event": "kill 2", "kind": "write", "gap_s": 9.0}], [{"event": "kill 3", "kind": "write", "gap_s": 8.0}]])
    assert k == {"write": {"gap_s": [7.0, 9.0, 8.0], "censored": [False] * 3, "median": 8.0}}, k
    print("analyze.py: self-check passed")


def kills(rounds):
    out = {}
    for windows in rounds:
        for w in windows:
            if w["event"].startswith("kill"):
                v = out.setdefault(w["kind"], {"gap_s": [], "censored": []})
                v["gap_s"].append(w["gap_s"])
                v["censored"].append(w.get("censored", False))
    for v in out.values():
        gaps = sorted(g for g in v["gap_s"] if g is not None)
        v["median"] = gaps[len(gaps) // 2] if gaps else None
    return out


def main(argv):
    cmd, rest = argv[0], argv[1:]
    o, pos = opts(rest, {"replica", "events", "skip", "from", "to", "bytes", "node", "at", "of", "last", "per-group"})
    f = lambda k: float(o[k]) if k in o else None
    if cmd == "resume":
        events, reqs = lines(pos[0]), [r for p in pos[1:] for r in lines(p)]
        out = resume(events, reqs, o.get("replica"))
    elif cmd == "freshness":
        searches = lines(pos[0])
        writes = lines(pos[1]) if len(pos) > 1 else []
        out = freshness(searches, writes, lines(o["events"]) if "events" in o else [])
    elif cmd == "idle":
        out = idle(lines(pos[0]), f("skip") or 0, f("per-group"))
    elif cmd == "elections":
        out = elections(lines(pos[0]), f("per-group"), f("from"), f("to"))
    elif cmd == "rate":
        out = rate(lines(pos[0]), f("last") or 10)
    elif cmd == "latency":
        out = latency(lines(pos[0]), f("skip") or 0)
    elif cmd == "staged":
        out = staged(lines(pos[0]))
    elif cmd == "cpu":
        out = cpu(lines(pos[0]), f("from"), f("to"))
    elif cmd == "amp":
        out = amp(lines(pos[0]), f("from"), f("to"), int(o["bytes"]))
    elif cmd == "peak":
        out = peak(lines(pos[0]), f("from"), f("to"))
    elif cmd == "catchup":
        out = catchup(lines(pos[0]), o["node"], f("at"), o["of"].split(",") if "of" in o else None)
    elif cmd == "probe":
        if "events" in o:
            out = probe_by_event(lines(pos[0]), lines(o["events"]))
        else:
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
