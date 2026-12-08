"""thoth-ng-yyyx.74: where a search's CPU goes, one Node against N, from the Time Profiler traces
run.sh records with PROFILE_S (macOS: xctrace, every process, the Servers' samples kept). Each
sample is put in the category of its innermost frame that names one (the engine's search, CBOR,
h2, the runtime's socket calls and wake-ups, ...), and each category's CPU is divided by the
searches sent while the trace ran (the rate times PROFILE_S). Prints, per kind, each category's
CPU per search on one Node, spread, and the extra.

Usage: python3 -I profile.py <results dir> | python3 -I profile.py --self-check"""
import re
import sys
import tempfile
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path

CRATES = set(
    "ciborium_ll ciborium h2 hyper_util hyper axum_core axum tower http_body_util http serde_json "
    "tracing_subscriber tracing_core tracing thoth_engine thoth_format thoth_server tokio mio std "
    "core alloc lsm_tree fjall crc32c futures_util bytes blake3 hashbrown lz4_flex uuid".split())

# The first that matches a frame's path, innermost frame first, is the sample's category.
CATEGORIES = [
    ("cbor", r"^ciborium"),
    ("json (API)", r"^serde_json"),
    ("logs", r"^tracing"),
    ("http/1 (API)", r"^hyper::proto::h1"),
    ("h2 (between Nodes)", r"^h2::|^hyper::proto::h2|^hyper::client|^hyper_util::client|^thoth_server::transport"),
    ("http, other", r"^hyper|^axum|^tower|^http"),
    ("engine: vector", r"^thoth_engine::vector|^thoth_format::(pq|ivf)"),
    ("engine: text", r"^thoth_engine::search"),
    ("engine: reads", r"^thoth_engine::(log|derived|fs|manifest)|^fjall|^lsm_tree|^crc32c|^lz4"),
    ("engine: other", r"^thoth_engine|^thoth_format"),
    ("server", r"^thoth_server"),
    ("runtime: sockets, wake-ups", r"^tokio|^mio"),
]


def path(symbol):
    """A v0-mangled Rust symbol's own path, from its crate on, e.g. `ciborium::de::...`; any other
    symbol as it is."""
    if not symbol.startswith("_R"):
        return symbol
    symbol = re.sub(r"C[sr][0-9A-Za-z]*_", "", symbol)  # crate hashes
    names, i = [], 2
    while i < len(symbol):
        m = re.match(r"(\d+)_?", symbol[i:])
        if not m:
            i += 1
            continue
        n, start = int(m.group(1)), i + len(m.group(0))
        name = symbol[start:start + n]
        if n and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            names.append(name)
            i = start + n
        else:
            i += len(m.group(0))
    at = next((k for k, x in enumerate(names) if x in CRATES), 0)
    return "::".join(names[at:])


def category(stack):
    for frame in stack:
        p = path(frame)
        for name, rx in CATEGORIES:
            if re.search(rx, p):
                return name
    return "other"


def samples(xml, pids):
    """(innermost-first frame names, weight in ns) of each sample of the processes `pids`, from an
    exported time-profile table, whose elements name a value once by id and refer to it after."""
    frames, stacks, weights, pid_of, process_pid = {}, {}, {}, {}, {}
    ref = lambda el: el.attrib.get("id") or el.attrib.get("ref")
    for _, el in ET.iterparse(xml, events=("end",)):
        if el.tag == "frame" and "id" in el.attrib:
            frames[el.attrib["id"]] = el.attrib.get("name", "?")
        elif el.tag == "weight" and "id" in el.attrib:
            weights[el.attrib["id"]] = int(el.text)
        elif el.tag == "pid" and "id" in el.attrib:
            pid_of[el.attrib["id"]] = el.text
        elif el.tag == "process" and "id" in el.attrib:
            p = el.find("pid")
            process_pid[el.attrib["id"]] = pid_of.get(ref(p)) if p is not None else None
        elif el.tag == "tagged-backtrace" and "id" in el.attrib:
            stacks[el.attrib["id"]] = [frames[ref(f)] for f in el.findall("frame")]
        elif el.tag == "row":
            p, w, bt = el.find("process"), el.find("weight"), el.find("tagged-backtrace")
            if p is not None and process_pid.get(ref(p)) in pids and bt is not None:
                yield stacks.get(ref(bt), []), weights[ref(w)] if w is not None else 1_000_000
            el.clear()


def per_search(xml, pids, searches):
    c = Counter()
    for stack, weight in samples(xml, pids):
        c[category(stack)] += weight / 1e6 / searches
    return c


def params(d):
    lines = (d / "params.env").read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if "=" in line)


def main(out):
    p = params(out)
    searches = float(p["RATES"].split()[0]) * float(p["PROFILE_S"])
    for mode in p["MODES"].split():
        one, spread = (
            per_search(out / s / f"{mode}-profile.xml", set((out / s / "pids.txt").read_text().split()), searches)
            for s in ("one", "spread"))
        print(f"\n{mode}, CPU ms per search, {p['PROFILE_S']} s at {p['RATES'].split()[0]}/s\n")
        print("| | one | spread | extra |\n|---|---|---|---|")
        for k in sorted(set(one) | set(spread), key=lambda k: one[k] - spread[k]):
            print(f"| {k} | {one[k]:.2f} | {spread[k]:.2f} | {spread[k] - one[k]:+.2f} |")
        t1, t2 = sum(one.values()), sum(spread.values())
        print(f"| total | {t1:.2f} | {t2:.2f} | {t2 - t1:+.2f} |")


def self_check():
    xml = """<?xml version="1.0"?><trace-query-result><node>
<row><process id="1"><pid id="2">7</pid></process><weight id="3">1000000</weight>
<tagged-backtrace id="4"><frame id="5" name="_RNvMs_NtCsabc_8ciborium2de12Deserializer4pull"/>
<frame id="6" name="_RNvNtCsdef_12thoth_server13shard_service5serve"/></tagged-backtrace></row>
<row><process ref="1"/><weight ref="3"/><tagged-backtrace ref="4"/></row>
<row><process id="8"><pid id="9">8</pid></process><weight ref="3"/>
<tagged-backtrace id="10"><frame ref="6"/></tagged-backtrace></row>
<row><process ref="1"/><weight ref="3"/><tagged-backtrace id="11"><frame ref="6"/></tagged-backtrace></row>
</node></trace-query-result>"""
    with tempfile.NamedTemporaryFile("w", suffix=".xml") as f:
        f.write(xml)
        f.flush()
        # Process 8's sample is left out; refs resolve; the innermost frame decides.
        assert per_search(f.name, {"7"}, 1) == {"cbor": 2.0, "server": 1.0}, per_search(f.name, {"7"}, 1)
    assert path("_RNvNtCs2eZVlh99885_12thoth_engine6vector6search7resolve") == "thoth_engine::vector::search::resolve"
    print("ok")


if __name__ == "__main__":
    self_check() if sys.argv[1:] == ["--self-check"] else main(Path(sys.argv[1]))
