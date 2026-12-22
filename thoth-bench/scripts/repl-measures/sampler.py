#!/usr/bin/env python3
"""thoth-ng-5eyq.15: samples the Nodes of a cluster.sh work directory W, one JSON line per tick
on OUT, until SIGTERM or SIGINT, or for --duration seconds.

Each tick reads each Node's PID from W/nodeI/pid again, so a restarted Node is followed (a PID
that is no longer a thoth-server reads as down). Per Node, key "n" -> "I":
- pid; from /proc (Linux): cpu_s (user + system), rss_kb, anon_kb (RssAnon), threads, ctx
  (voluntary + involuntary context switches summed over its threads), read_bytes and write_bytes
  (/proc/PID/io: bytes it caused to be read from and written to storage), fds. On macOS only
  cpu_s and rss_kb, from ps; the rest null.
- every --metrics-every seconds, from its admin listener's /metrics: replicas, primary, terms
  (summed over its Replicas: their Primary terms, so a rise counts elections its Replicas saw),
  applied, purged (summed applied and purged Replication WAL entries), refused (searches its
  Replicas refused as not fresh), age_min and age_max (the finite Confirmation age gauges, in
  seconds: each set as a probe completes, so about a probe's latency), age_inf (its Replicas
  holding no Confirmation), lag_applied, lag_indexed, lag_visible (summed lag gauges). A Node
  not answering within a second has no "m".
- with --du: du (bytes allocated under W/nodeI).
Host: lo = [tx_bytes, tx_packets] of the loopback (Linux /sys, null elsewhere: every Node talks
over loopback, so this is the cluster's traffic and the clients', the host's other loopback
users included), fs_used (bytes used on W's filesystem).

Usage: sampler.py W OUT [--interval 1] [--duration S] [--metrics-every S, 0 never] [--du]
       sampler.py --self-check"""
import json
import os
import re
import signal
import subprocess
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

LINUX = sys.platform.startswith("linux")
TICK = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100
PORT = int(os.environ.get("PORT", "18080"))


def parse_stat(text):
    """CPU seconds (user + system) from /proc/PID/stat; the command may hold spaces and ')'."""
    fields = text[text.rindex(")") + 2 :].split()
    return (int(fields[11]) + int(fields[12])) / TICK


def parse_status(text):
    """The fields of /proc/PID/status (or a task's) as {name: first word}."""
    out = {}
    for line in text.splitlines():
        name, _, value = line.partition(":")
        if value.strip():
            out[name] = value.split()[0]
    return out


def parse_io(text):
    return {k: int(v) for k, v in (line.split(": ") for line in text.splitlines() if ": " in line)}


def parse_metrics(text):
    """The summed gauges this sampler keeps, from a Prometheus text exposition."""
    sums = {}
    ages = []
    for line in text.splitlines():
        if not line or line[0] == "#":
            continue
        m = re.match(r"([a-z_:]+)(\{[^}]*\})?\s+(\S+)", line)
        if not m:
            continue
        name, value = m.group(1), float(m.group(3))
        if name == "thoth_replication_confirmation_age_seconds":
            ages.append(value)
        else:
            sums[name] = sums.get(name, 0.0) + value
    p = "thoth_replication_"
    finite = [a for a in ages if a != float("inf")]
    get = lambda n: sums.get(p + n)
    return {
        "replicas": get("replicas"),
        "primary": get("primary_replicas"),
        "terms": get("terms"),
        "applied": get("applied_entries"),
        "purged": get("purged_entries"),
        "refused": get("searches_refused_total") or 0.0,
        "age_min": min(finite) if finite else None,
        "age_max": max(finite) if finite else None,
        "age_inf": len(ages) - len(finite),
        "lag_applied": get("committed_applied_entries"),
        "lag_indexed": get("applied_indexed_seqs"),
        "lag_visible": get("applied_visible_seqs"),
    }


def read(path):
    with open(path) as f:
        return f.read()


def thoth_pid(node_dir):
    """The PID in node_dir/pid if it is a running thoth-server, else None."""
    try:
        pid = int(read(os.path.join(node_dir, "pid")).strip())
        if LINUX:
            return pid if "thoth-server" in read(f"/proc/{pid}/comm") else None
        comm = subprocess.run(["ps", "-o", "comm=", "-p", str(pid)], capture_output=True, text=True)
        return pid if "thoth-server" in comm.stdout else None
    except (OSError, ValueError):
        return None


def proc_sample(pid):
    if not LINUX:
        out = subprocess.run(["ps", "-o", "rss=,time=", "-p", str(pid)], capture_output=True, text=True)
        rss, cpu = out.stdout.split()
        secs = 0.0
        for part in cpu.split(":"):
            secs = secs * 60 + float(part)
        return {"cpu_s": secs, "rss_kb": int(rss)}
    base = f"/proc/{pid}"
    status = parse_status(read(base + "/status"))
    io = parse_io(read(base + "/io"))
    ctx = 0
    for task in os.listdir(base + "/task"):
        try:
            s = parse_status(read(f"{base}/task/{task}/status"))
            ctx += int(s["voluntary_ctxt_switches"]) + int(s["nonvoluntary_ctxt_switches"])
        except (OSError, KeyError):
            pass  # a thread that ended meanwhile
    return {
        "cpu_s": parse_stat(read(base + "/stat")),
        "rss_kb": int(status["VmRSS"]),
        "anon_kb": int(status.get("RssAnon", 0)),
        "threads": int(status["Threads"]),
        "ctx": ctx,
        "read_bytes": io["read_bytes"],
        "write_bytes": io["write_bytes"],
        "fds": len(os.listdir(base + "/fd")),
    }


def du(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            try:
                total += os.lstat(os.path.join(root, f)).st_blocks * 512
            except OSError:
                pass  # removed meanwhile
    return total


def scrape(i):
    url = f"http://127.0.0.1:{PORT + 10 * (i - 1) + 1}/metrics"
    try:
        with urllib.request.urlopen(url, timeout=1) as r:
            return parse_metrics(r.read().decode())
    except (OSError, ValueError):
        return None


def loopback():
    if not LINUX:
        return None
    s = "/sys/class/net/lo/statistics/"
    return [int(read(s + "tx_bytes")), int(read(s + "tx_packets"))]


def tick(w, with_metrics, with_du, pool):
    nodes = sorted(int(d[4:]) for d in os.listdir(w) if re.fullmatch(r"node\d+", d))
    scraped = dict(zip(nodes, pool.map(scrape, nodes))) if with_metrics else {}
    out = {}
    for i in nodes:
        d = os.path.join(w, f"node{i}")
        pid = thoth_pid(d)
        n = {"pid": pid}
        if pid:
            try:
                n.update(proc_sample(pid))
            except (OSError, ValueError, KeyError):
                n["pid"] = None  # ended while read
        if scraped.get(i):
            n["m"] = scraped[i]
        if with_du:
            n["du"] = du(d)
        out[str(i)] = n
    st = os.statvfs(w)
    return {"lo": loopback(), "fs_used": (st.f_blocks - st.f_bfree) * st.f_frsize, "n": out}


def main(argv):
    w, out = argv[0], argv[1]
    opts = {"--interval": 1.0, "--duration": 0.0, "--metrics-every": None}
    with_du = "--du" in argv
    rest = [a for a in argv[2:] if a != "--du"]
    for flag, value in zip(rest[::2], rest[1::2]):
        if flag not in opts:
            sys.exit(f"sampler.py: unknown flag {flag}")
        opts[flag] = float(value)
    interval = opts["--interval"]
    metrics_every = interval if opts["--metrics-every"] is None else opts["--metrics-every"]
    stop = []
    signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
    signal.signal(signal.SIGINT, lambda *_: stop.append(1))
    start = time.time()
    last_metrics = None
    with open(out, "a") as f, ThreadPoolExecutor(8) as pool:
        while not stop:
            now = time.time()
            due = metrics_every > 0 and (last_metrics is None or now - last_metrics >= metrics_every - 1e-3)
            if due:
                last_metrics = now
            line = {"t": round(now, 3), **tick(w, due, with_du, pool)}
            f.write(json.dumps(line, separators=(",", ":")) + "\n")
            f.flush()
            if opts["--duration"] and now - start >= opts["--duration"]:
                break
            time.sleep(max(0.0, interval - (time.time() - now)))


def self_check():
    stat = "4242 (thoth server) S 1 4242 4242 0 -1 4194560 900 0 0 0 250 120 0 0 20 0 37 0 99 0 0"
    assert parse_stat(stat) == 370 / TICK, parse_stat(stat)
    status = "Name:\tthoth-server\nVmRSS:\t  123456 kB\nRssAnon:\t  100000 kB\nThreads:\t37\n" \
        "voluntary_ctxt_switches:\t150\nnonvoluntary_ctxt_switches:\t7\n"
    s = parse_status(status)
    assert (s["VmRSS"], s["RssAnon"], s["Threads"]) == ("123456", "100000", "37"), s
    assert int(s["voluntary_ctxt_switches"]) + int(s["nonvoluntary_ctxt_switches"]) == 157
    io = parse_io("rchar: 10\nwchar: 20\nsyscr: 1\nsyscw: 2\nread_bytes: 4096\nwrite_bytes: 8192\n"
                  "cancelled_write_bytes: 0\n")
    assert (io["read_bytes"], io["write_bytes"]) == (4096, 8192), io
    metrics = """# HELP thoth_replication_terms x
# TYPE thoth_replication_terms gauge
thoth_replication_terms 7
thoth_replication_primary_replicas 1
thoth_replication_replicas 2
thoth_replication_applied_entries 300
thoth_replication_purged_entries 0
thoth_replication_confirmation_age_seconds{collection="c",shard="1"} 0.004
thoth_replication_confirmation_age_seconds{collection="c",shard="2"} +Inf
thoth_replication_confirmation_age_seconds{collection="c",shard="3"} 0.020
thoth_replication_searches_refused_total{collection="c",shard="1"} 2
thoth_replication_searches_refused_total{collection="c",shard="2"} 3
thoth_replication_committed_applied_entries{collection="c",shard="1"} 1
thoth_api_requests_total{route="search"} 9
"""
    m = parse_metrics(metrics)
    want = {"terms": 7, "primary": 1, "replicas": 2, "applied": 300, "purged": 0, "refused": 5,
            "age_min": 0.004, "age_max": 0.020, "age_inf": 1, "lag_applied": 1}
    for k, v in want.items():
        assert m[k] == v, (k, m[k], v)
    assert m["lag_indexed"] is None
    print("sampler.py: self-check passed")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-check"]:
        self_check()
    elif len(sys.argv) < 3:
        sys.exit(__doc__)
    else:
        main(sys.argv[1:])
