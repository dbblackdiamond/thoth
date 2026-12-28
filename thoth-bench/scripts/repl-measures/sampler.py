#!/usr/bin/env python3
"""thoth-ng-5eyq.15: samples the Nodes of a cluster.sh work directory W, one JSON line per tick
on OUT, until SIGTERM or SIGINT, or for --duration seconds.

Each tick reads each Node's PID from W/nodeI/pid again, so a restarted Node is followed (a PID
that is no longer a thoth-server reads as down). The tick's "t" is when /proc was read, every
Node's first, before any /metrics scrape, so a hung Node delays no reading. Per Node, key "n" ->
"I":
- pid; from /proc (Linux): cpu_s (user + system), rss_kb, anon_kb (RssAnon), threads, ctx
  (voluntary + involuntary context switches summed over its threads), read_bytes and write_bytes
  (/proc/PID/io: bytes the process dirtied for storage, counted when dirtied: page-cache data
  later dropped, as a purged Replication WAL segment's, counts; the filesystem's journal does
  not), fds. On macOS only cpu_s and rss_kb, from ps; the rest null.
- every --metrics-every seconds, from its admin listener's /metrics, with "t" when scraped:
  replicas, primary, terms (summed over its Replicas: each one's current term, so one election
  in a group raises every Replica's by one), applied, purged (summed applied and purged
  Replication WAL entries), refused (searches its Replicas refused as not fresh), age_min and
  age_max (the finite Confirmation age gauges, in seconds: each set after a probe to the age of
  the youngest Confirmation held, so about a probe's latency while probes succeed, growing while
  they fail), age_inf (its Replicas holding no Confirmation), lag_applied, lag_indexed,
  lag_visible (summed lag gauges). A Node not answering within 0.5 s has no "m".
- with --du: du (bytes allocated under W/nodeI), on the first tick and the last only (a walk of
  every file each tick would perturb the host).
Host: lo = [tx_bytes, tx_packets] of the loopback (Linux /sys, null elsewhere: every Node talks
over loopback, so this is the cluster's traffic and the clients', the host's other loopback
users included), fs_used (bytes used on W's filesystem), dw (bytes written to W's block device,
/sys/dev/block/MAJ:MIN/stat sectors written x 512: every process's, the journal included; null
elsewhere).

--staged DIR: instead, each --interval (0.2 s) one line {"t", "fs_used", "staged": bytes
allocated under DIR/collections/*/*/gen-*, "paths": how many}, of those marked IMPORTING: the Shard
snapshots a Node imports as they come, cheap to walk.

Usage: sampler.py W OUT [--interval 1] [--duration S] [--metrics-every S, 0 never] [--du]
       sampler.py --staged DIR OUT [--interval 0.2]
       sampler.py --self-check"""
import glob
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


def parse_blockstat(text):
    """Bytes written from /sys/block/*/stat: its 7th field, sectors written, of 512 bytes."""
    return int(text.split()[6]) * 512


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
    if not os.path.isdir(path):
        try:
            return os.lstat(path).st_blocks * 512
        except OSError:
            return 0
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
        with urllib.request.urlopen(url, timeout=0.5) as r:
            m = parse_metrics(r.read().decode())
        m["t"] = round(time.time(), 3)
        return m
    except (OSError, ValueError):
        return None


def loopback():
    if not LINUX:
        return None
    s = "/sys/class/net/lo/statistics/"
    return [int(read(s + "tx_bytes")), int(read(s + "tx_packets"))]


def blockstat_path(w):
    """W's block device's stat file, or None (not Linux, or not found)."""
    if not LINUX:
        return None
    dev = os.stat(w).st_dev
    path = f"/sys/dev/block/{os.major(dev)}:{os.minor(dev)}/stat"
    return path if os.path.exists(path) else None


def fs_used(w):
    st = os.statvfs(w)
    return (st.f_blocks - st.f_bfree) * st.f_frsize


def tick(w, with_metrics, with_du, pool, block):
    nodes = sorted(int(d[4:]) for d in os.listdir(w) if re.fullmatch(r"node\d+", d))
    t = time.time()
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
        out[str(i)] = n
    line = {"t": round(t, 3), "lo": loopback(), "fs_used": fs_used(w),
            "dw": parse_blockstat(read(block)) if block else None, "n": out}
    # After every reading: a hung Node's scrape waits its timeout, in parallel with the others'.
    if with_metrics:
        for i, m in zip(nodes, pool.map(scrape, nodes)):
            if m:
                out[str(i)]["m"] = m
    if with_du:
        for i in nodes:
            out[str(i)]["du"] = du(os.path.join(w, f"node{i}"))
    return line


def staged_main(argv):
    d, out = argv[0], argv[1]
    interval = float(argv[argv.index("--interval") + 1]) if "--interval" in argv else 0.2
    stop = []
    signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
    signal.signal(signal.SIGINT, lambda *_: stop.append(1))
    with open(out, "a") as f:
        while not stop:
            now = time.time()
            marks = glob.glob(os.path.join(d, "collections", "*", "*", "gen-*", "IMPORTING"))
            paths = [os.path.dirname(m) for m in marks]
            line = {"t": round(now, 3), "fs_used": fs_used(d), "staged": sum(du(p) for p in paths),
                    "paths": len(paths)}
            f.write(json.dumps(line, separators=(",", ":")) + "\n")
            f.flush()
            time.sleep(max(0.0, interval - (time.time() - now)))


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
    block = blockstat_path(w)
    with open(out, "a") as f, ThreadPoolExecutor(8) as pool:
        first = True
        while True:
            now = time.time()
            # The last tick: stopped by a signal (during the sleep below), or the duration reached.
            last = bool(stop) or bool(opts["--duration"] and now - start >= opts["--duration"])
            due = metrics_every > 0 and (last or last_metrics is None or now - last_metrics >= metrics_every - 1e-3)
            if due:
                last_metrics = now
            line = tick(w, due, with_du and (first or last), pool, block)
            f.write(json.dumps(line, separators=(",", ":")) + "\n")
            f.flush()
            first = False
            if last:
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
    block = "  187052     5033 13148314    48121   962155   587470 51520786  1208437        0   567636  1271240"
    assert parse_blockstat(block) == 51520786 * 512, parse_blockstat(block)
    metrics ="""# HELP thoth_replication_terms x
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
    elif sys.argv[1:2] == ["--staged"] and len(sys.argv) >= 4:
        staged_main(sys.argv[2:])
    elif len(sys.argv) < 3:
        sys.exit(__doc__)
    else:
        main(sys.argv[1:])
