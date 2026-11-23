#!/usr/bin/env python3
"""Nested corpora of thoth-ng-nre.10: one order of MS MARCO v2 passages whose first N are the corpus of size N.

usage: nre10-corpus.py MSMARCO_DIR MXBAI_DIR OUT_DIR [--sizes 250000,1000000,4000000,max]

The corpus keeps every relevant passage (grade >= 1 in the dev, TREC DL 2021 or 2022 qrels) and samples the
full collection uniformly at one rate r for everything else, nested in N. Each passage of the mxbai 10M
encoding (MXBAI_DIR, msmarco-v2-mxbai.py) gets a key:
  relevant                  -1 (always first; ties by unit)
  judged non-relevant       unit(pid)
  not judged                unit(pid) * s, s = the 40M selection's rate of non-judged passages
and the corpus of size N is the first N by key: a judged non-relevant passage is in with unit < r, a non-judged
one of the selection with unit < r / s, so each at rate r of the full collection. The encoding holds the
non-judged passages with unit < its subset fraction F only, so the order is the true one while the key stays
below F * s: `max`, about 9.97M. Sizes above it are refused.
Writes, in OUT_DIR, up to max passages in key order:
  corpus.tsv   pid<TAB>text, whitespace runs collapsed to one space (as msmarco-v2-prep.py)
  corpus.f16   raw little-endian fp16 [max, 1024]: the passages' mxbai rows, same order
  corpus.json  n (= max), s, F, counts, the requested sizes and the key of each one's last passage; written
               last, so it marks a complete corpus
MSMARCO_DIR is only read (NFS, untrusted): run with python -I from outside it. Needs numpy; pigz if found.
"""
import argparse
import glob
import hashlib
import json
import os
import re
import shutil
import subprocess
import time
from multiprocessing import Pool

import numpy as np

QRELS = ["passv2_dev_qrels.tsv", "2021.qrels.pass.final.txt", "2022.qrels.pass.withDupes.txt"]
SEL = "colbertv2_fp16_40m"
# MS MARCO v2 passage collection size (msmarco_v2_passage, 70 files).
COLLECTION = 138_364_198
REL_COUNT = 68_020  # grade >= 1 in the three qrels (bead notes)
DIM = 1024
HEAD = b'{"pid": "'


def unit(pid):
    """A pid's place in [0, 1), as msmarco-v2-mxbai.py's."""
    return int.from_bytes(hashlib.blake2b(pid.encode(), digest_size=8).digest(), "little") / 2**64


def read_qrels(d):
    """(relevant, judged) pid sets of the three qrels files."""
    rel, judged = set(), set()
    for name in QRELS:
        with open(f"{d}/{name}") as f:
            for line in f:
                p = line.split()
                if len(p) >= 4:
                    judged.add(p[2])
                    if int(p[3]) >= 1:
                        rel.add(p[2])
    return rel, judged


def scan(job):
    """[(rank, text)] of the wanted pids of one collection file."""
    path, want = job
    out = []
    z = subprocess.Popen([shutil.which("pigz") or "gzip", "-dc", path], stdout=subprocess.PIPE, bufsize=1 << 20)
    for line in z.stdout:
        assert line.startswith(HEAD), line[:40]
        pid = line[len(HEAD):line.index(b'"', len(HEAD))].decode()
        r = want.get(pid)
        if r is not None:
            out.append((r, " ".join(json.loads(line)["passage"].split())))
    assert z.wait() == 0, f"{path}: decompression failed"
    assert len(out) == len(want), f"{path}: found {len(out)} of {len(want)} pids"
    return out


def parse_sizes(text, mx):
    sizes = [mx if s.strip() == "max" else int(float(s)) for s in text.split(",")]
    assert sizes == sorted(set(sizes)), f"sizes must ascend: {sizes}"
    bad = [n for n in sizes if not 0 < n <= mx]
    assert not bad, f"sizes {bad} past max {mx}: the 10M encoding cannot give a uniform sample that large"
    return sizes


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("msmarco_dir")
    ap.add_argument("mxbai_dir")
    ap.add_argument("out_dir")
    ap.add_argument("--sizes", default="250000,1000000,4000000,max")
    ap.add_argument("--collection", type=int, default=COLLECTION, help="collection size (tests only)")
    a = ap.parse_args()
    d, mx, out = a.msmarco_dir, a.mxbai_dir, a.out_dir
    os.makedirs(out, exist_ok=True)
    t0 = time.time()
    rel, judged = read_qrels(d)
    if a.collection == COLLECTION:
        assert len(rel) == REL_COUNT, f"{len(rel)} relevant pids, expected {REL_COUNT}"
    selection = sum(json.load(open(p))["n_passages"] for p in glob.glob(f"{d}/{SEL}/shard_*.json"))
    s = (selection - len(judged)) / (a.collection - len(judged))
    print(f"{len(rel)} relevant, {len(judged)} judged; selection {selection}, s = {s:.6f}", flush=True)

    metas = sorted(glob.glob(f"{mx}/shard_*.json"))
    fractions = {json.load(open(m))["subset_fraction"] for m in metas}
    assert len(fractions) == 1, f"mxbai shards of several subset fractions: {fractions}"
    frac = fractions.pop()
    pids, shard_rows = [], []  # shard_rows[i] = (shard number, row count)
    for m in metas:
        meta = json.load(open(m))
        sh = meta["shard"]
        with open(f"{mx}/pids_{sh:02d}.txt") as f:
            sp = [line.rstrip("\n") for line in f]
        assert len(sp) == meta["n_passages"], f"mxbai shard {sh:02d}: {len(sp)} pids"
        assert os.path.getsize(f"{mx}/emb_{sh:02d}.f16") == len(sp) * DIM * 2, f"mxbai shard {sh:02d}: emb size"
        pids += sp
        shard_rows.append((sh, len(sp)))
    assert len(set(pids)) == len(pids), "a pid twice in the mxbai encoding"
    missing = judged - set(pids)
    assert not missing, f"{len(missing)} judged pids lack an mxbai row, e.g. {sorted(missing)[:3]}"
    print(f"{len(pids)} mxbai passages (fraction {frac}) read in {time.time() - t0:.0f} s", flush=True)

    units = np.fromiter((unit(p) for p in pids), dtype=np.float64, count=len(pids))
    cls = np.fromiter((0 if p in rel else 1 if p in judged else 2 for p in pids), dtype=np.int8, count=len(pids))
    keys = np.where(cls == 0, -1.0, np.where(cls == 1, units, units * s))
    order = np.lexsort((units, keys))
    limit = frac * s
    n = int(np.searchsorted(keys[order], limit, side="left"))
    sizes = parse_sizes(a.sizes, n)
    order = order[:n]
    rank = np.full(len(pids), -1, dtype=np.int64)
    rank[order] = np.arange(n)
    assert (rank[cls == 0] >= 0).all(), "a relevant passage outside the corpus"
    counts = {c: int((cls[order] == i).sum()) for i, c in enumerate(["relevant", "judged_nonrelevant", "not_judged"])}
    print(f"max {n}: {counts}; keyed in {time.time() - t0:.0f} s", flush=True)

    # mxbai rows written at their rank through a memmap: never all in memory.
    emb = np.memmap(f"{out}/corpus.f16.tmp", dtype="<f2", mode="w+", shape=(n, DIM))
    at = 0
    for sh, rows in shard_rows:
        r = rank[at:at + rows]
        keep = np.flatnonzero(r >= 0)
        keep = keep[np.argsort(r[keep])]
        src = np.memmap(f"{mx}/emb_{sh:02d}.f16", dtype="<f2", mode="r", shape=(rows, DIM))
        emb[r[keep]] = src[keep]
        del src
        at += rows
    emb.flush()
    del emb
    print(f"corpus.f16 written in {time.time() - t0:.0f} s", flush=True)

    jobs = {}
    for i in order:
        p = pids[i]
        f = p.rsplit("_", 1)[0]
        assert re.fullmatch(r"msmarco_passage_\d\d", f), p
        jobs.setdefault(f, {})[p] = int(rank[i])
    texts = [None] * n
    with Pool(os.cpu_count()) as pool:
        work = [(f"{d}/msmarco_v2_passage/{f}.gz", want) for f, want in sorted(jobs.items())]
        for got in pool.imap_unordered(scan, work):
            for r, text in got:
                texts[r] = text
            print(f"texts: {sum(t is not None for t in texts)} of {n}", flush=True)
    assert all(t is not None for t in texts), "a corpus passage without text"
    with open(f"{out}/corpus.tsv.tmp", "w") as f:
        for i, text in zip(order, texts):
            f.write(f"{pids[i]}\t{text}\n")
    os.replace(f"{out}/corpus.f16.tmp", f"{out}/corpus.f16")
    os.replace(f"{out}/corpus.tsv.tmp", f"{out}/corpus.tsv")
    sk = keys[order]
    meta = {"n": n, "max": n, "s": s, "subset_fraction": frac, "key_limit": limit, "collection": a.collection,
            "selection": selection, "judged": len(judged), "counts": counts,
            "sizes": {str(N): {"key": float(sk[N - 1]),
                               "relevant": int((cls[order[:N]] == 0).sum()),
                               "judged_nonrelevant": int((cls[order[:N]] == 1).sum()),
                               "not_judged": int((cls[order[:N]] == 2).sum())} for N in sizes},
            "seconds": round(time.time() - t0, 1)}
    with open(f"{out}/corpus.json.tmp", "w") as f:
        json.dump(meta, f, indent=1)
    os.replace(f"{out}/corpus.json.tmp", f"{out}/corpus.json")
    print(f"DONE {json.dumps(meta)}", flush=True)


if __name__ == "__main__":
    main()
