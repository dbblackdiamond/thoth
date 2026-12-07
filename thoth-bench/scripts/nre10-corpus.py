#!/usr/bin/env python3
"""Nested corpora of thoth-ng-nre.10: one order of MS MARCO v2 passages whose first N are the corpus of size N.

usage: nre10-corpus.py MSMARCO_DIR MXBAI_DIR OUT_DIR [--sizes 250000,1000000,4000000,max]

The corpus keeps every relevant passage (grade >= 1 in the dev, TREC DL 2021 or 2022 qrels) and samples the
full collection uniformly at one rate r for everything else, nested in N. Each passage of the mxbai encoding
(MXBAI_DIR, msmarco-v2-mxbai.py) gets a key:
  relevant                  -1 (always first; ties by unit)
  judged non-relevant       unit(pid)
  not judged                unit(pid) * s
and the corpus of size N is the first N by key. Two encodings:
- The 10M encoding of the 40M ColBERTv2 selection: s = the selection's rate of non-judged passages, so a
  judged non-relevant passage is in with unit < r, a non-judged one of the selection with unit < r / s, each
  at rate r of the full collection. The encoding holds the non-judged passages with unit < its subset
  fraction F only, so the order is the true one while the key stays below F * s: `max`, about 9.97M.
- An encoding of every passage (msmarco-v2-mxbai.py --all; each shard_SS.json says "passages": "all"):
  s = 1 and F = 1, every passage at rate r, and `max` is the whole collection (138M, 283 GB of corpus.f16).
Sizes above max are refused. The corpus written is the largest size asked for.
Writes, in OUT_DIR, that many passages in key order:
  corpus.tsv   pid<TAB>text, whitespace runs collapsed to one space (as msmarco-v2-prep.py)
  corpus.f16   raw little-endian fp16 [n, 1024]: the passages' mxbai rows, same order
  corpus.json  n, max, s, F, counts, the requested sizes and the key of each one's last passage; written
               last, so it marks a complete corpus
Each shard's rows and texts go to OUT_DIR/tmp in corpus order first, then merge into the outputs, so every
write is sequential (OUT_DIR may be NFS). Room needed in OUT_DIR: twice the outputs, about 190 GB at 40M.
Memory: about 45 B per mxbai passage (6 GB for every passage), and per worker one shard's selected rows.
MSMARCO_DIR and MXBAI_DIR are only read (NFS, untrusted): run with python -I from outside them. Needs numpy;
pigz if found.
"""
import argparse
import glob
import hashlib
import heapq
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
# A pid is its collection file and the byte offset of its line there; held as file << 40 | offset.
PID = re.compile(r"msmarco_passage_(\d\d)_(0|[1-9]\d*)")
OFFSET_BITS = 40
CHUNK = 1 << 16  # corpus.f16 rows merged at a time (128 MiB)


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


def init_sets(rel, judged):
    global REL, JUDGED
    REL, JUDGED = rel, judged


def key_shard(job):
    """One mxbai shard's pids as (codes, units, classes, judged pids found): 0 relevant, 1 judged, 2 not."""
    mx, meta = job
    sh = meta["shard"]
    with open(f"{mx}/pids_{sh:02d}.txt") as f:
        sp = [line.rstrip("\n") for line in f]
    assert len(sp) == meta["n_passages"], f"mxbai shard {sh:02d}: {len(sp)} pids"
    assert os.path.getsize(f"{mx}/emb_{sh:02d}.f16") == len(sp) * DIM * 2, f"mxbai shard {sh:02d}: emb size"
    codes = np.empty(len(sp), dtype=np.int64)
    for i, p in enumerate(sp):
        m = PID.fullmatch(p)
        assert m, f"mxbai shard {sh:02d}: pid {p!r}"
        codes[i] = int(m.group(1)) << OFFSET_BITS | int(m.group(2))
    units = np.fromiter((unit(p) for p in sp), dtype=np.float64, count=len(sp))
    cls = np.fromiter((0 if p in REL else 1 if p in JUDGED else 2 for p in sp), dtype=np.int8, count=len(sp))
    return codes, units, cls, JUDGED.intersection(sp)


def scan(job):
    """Writes tmp/text_FF.tsv, `rank<TAB>pid<TAB>text` of the wanted lines of collection file FF, by rank."""
    path, f, offsets, ranks, tmp = job
    want = dict(zip(offsets.tolist(), ranks.tolist()))
    prefix = f"msmarco_passage_{f:02d}_"
    out = []
    z = subprocess.Popen([shutil.which("pigz") or "gzip", "-dc", path], stdout=subprocess.PIPE, bufsize=1 << 20)
    for line in z.stdout:
        assert line.startswith(HEAD), line[:40]
        pid = line[len(HEAD):line.index(b'"', len(HEAD))].decode()
        assert pid.startswith(prefix), f"{path}: pid {pid}"
        r = want.get(int(pid[len(prefix):]))
        if r is not None:
            out.append((r, pid, " ".join(json.loads(line)["passage"].split())))
    assert z.wait() == 0, f"{path}: decompression failed"
    assert len(out) == len(want), f"{path}: found {len(out)} of {len(want)} pids"
    out.sort()
    with open(f"{tmp}/text_{f:02d}.tsv", "w") as o:
        o.writelines(f"{r}\t{pid}\t{text}\n" for r, pid, text in out)
    return len(out)


def parse_sizes(text, mx):
    sizes = [mx if s.strip() == "max" else int(float(s)) for s in text.split(",")]
    assert sizes == sorted(set(sizes)), f"sizes must ascend: {sizes}"
    bad = [n for n in sizes if not 0 < n <= mx]
    assert not bad, f"sizes {bad} past max {mx}: the encoding cannot give a uniform sample that large"
    return sizes


def write_rows(mx, out, tmp, shard_rows, rank, n):
    """corpus.f16.tmp: each shard's corpus rows in rank order to a run file, then the runs merged by rank."""
    shard_of = np.empty(n, dtype=np.int16)  # index into shard_rows of each rank's row
    at = 0
    for k, (sh, rows) in enumerate(shard_rows):
        r = rank[at:at + rows]
        keep = np.flatnonzero(r >= 0)
        shard_of[r[keep]] = k
        src = np.memmap(f"{mx}/emb_{sh:02d}.f16", dtype="<f2", mode="r", shape=(rows, DIM))
        block = np.asarray(src[keep])  # read in file order
        block[np.argsort(r[keep])].tofile(f"{tmp}/emb_{k}.run")
        del src, block
        at += rows
    runs = [open(f"{tmp}/emb_{k}.run", "rb") for k in range(len(shard_rows))]
    with open(f"{out}/corpus.f16.tmp", "wb") as w:
        for a in range(0, n, CHUNK):
            so = shard_of[a:a + CHUNK]
            at_rank = np.argsort(so, kind="stable")  # each shard's ranks in this chunk, ascending
            count = np.bincount(so, minlength=len(runs))
            buf = np.empty((len(so), DIM), dtype="<f2")
            pos = 0
            for k in np.flatnonzero(count):
                c = int(count[k])
                buf[at_rank[pos:pos + c]] = np.frombuffer(runs[k].read(c * DIM * 2), dtype="<f2").reshape(c, DIM)
                pos += c
            buf.tofile(w)
    assert all(f.read(1) == b"" for f in runs), "a run longer than its ranks"
    for f in runs:
        f.close()


def write_texts(d, out, tmp, codes, rank, n):
    """corpus.tsv.tmp: each collection file's corpus texts in rank order, then those files merged by rank."""
    sel = np.flatnonzero(rank >= 0)
    files, offsets, ranks = codes[sel] >> OFFSET_BITS, codes[sel] & ((1 << OFFSET_BITS) - 1), rank[sel]
    by_file = np.argsort(files, kind="stable")
    names = np.unique(files)
    bounds = np.searchsorted(files[by_file], names, side="left").tolist() + [len(sel)]
    work = [(f"{d}/msmarco_v2_passage/msmarco_passage_{int(f):02d}.gz", int(f),
             offsets[by_file[bounds[i]:bounds[i + 1]]], ranks[by_file[bounds[i]:bounds[i + 1]]], tmp)
            for i, f in enumerate(names)]
    done = 0
    with Pool(os.cpu_count()) as pool:
        for got in pool.imap_unordered(scan, work):
            done += got
            print(f"texts: {done} of {n}", flush=True)
    parts = [open(f"{tmp}/text_{int(f):02d}.tsv") for f in names]
    expect = 0
    with open(f"{out}/corpus.tsv.tmp", "w") as w:
        for line in heapq.merge(*parts, key=lambda line: int(line[:line.index("\t")])):
            r, rest = line.split("\t", 1)
            assert int(r) == expect, f"text of rank {expect} missing"
            w.write(rest)
            expect += 1
    assert expect == n, f"{expect} texts of {n}"
    for f in parts:
        f.close()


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
    tmp = f"{out}/tmp"
    shutil.rmtree(tmp, ignore_errors=True)
    os.makedirs(tmp)
    t0 = time.time()
    rel, judged = read_qrels(d)
    if a.collection == COLLECTION:
        assert len(rel) == REL_COUNT, f"{len(rel)} relevant pids, expected {REL_COUNT}"

    metas = [json.load(open(m)) for m in sorted(glob.glob(f"{mx}/shard_*.json"))]
    fractions = {m["subset_fraction"] for m in metas}
    assert len(fractions) == 1, f"mxbai shards of several subset fractions: {fractions}"
    frac = fractions.pop()
    every = {m.get("passages") == "all" for m in metas}
    assert len(every) == 1, "mxbai shards of both kinds: every passage, and a selection's"
    every = every.pop()
    selection = sum(json.load(open(p))["n_passages"] for p in glob.glob(f"{d}/{SEL}/shard_*.json"))
    # Non-judged passages come from the ColBERTv2 selection in the 10M encoding, from everywhere in an --all one.
    s = 1.0 if every else (selection - len(judged)) / (a.collection - len(judged))
    assert not every or frac == 1.0, f"an encoding of every passage with subset fraction {frac}"
    print(f"{len(rel)} relevant, {len(judged)} judged; selection {selection}, every passage {every}, s = {s:.6f}",
          flush=True)

    with Pool(os.cpu_count(), initializer=init_sets, initargs=(rel, judged)) as pool:
        parts = pool.map(key_shard, [(mx, m) for m in metas])
    shard_rows = [(m["shard"], len(p[0])) for m, p in zip(metas, parts)]
    codes = np.concatenate([p[0] for p in parts])
    units = np.concatenate([p[1] for p in parts])
    cls = np.concatenate([p[2] for p in parts])
    found = set().union(*(p[3] for p in parts))
    del parts
    assert len(np.unique(codes)) == len(codes), "a pid twice in the mxbai encoding"
    missing = judged - found
    assert not missing, f"{len(missing)} judged pids lack an mxbai row, e.g. {sorted(missing)[:3]}"
    if every:
        assert len(codes) == a.collection, f"{len(codes)} passages in an encoding of all {a.collection}"
    print(f"{len(codes)} mxbai passages (fraction {frac}) read in {time.time() - t0:.0f} s", flush=True)

    keys = np.where(cls == 0, -1.0, np.where(cls == 1, units, units * s))
    order = np.lexsort((units, keys))
    limit = frac * s
    mx_n = int(np.searchsorted(keys[order], limit, side="left"))
    sizes = parse_sizes(a.sizes, mx_n)
    n = sizes[-1]
    order = order[:n].copy()
    rank = np.full(len(codes), -1, dtype=np.int64)
    rank[order] = np.arange(n)
    assert (rank[cls == 0] >= 0).all(), "a relevant passage outside the corpus"
    counts = {c: int((cls[order] == i).sum()) for i, c in enumerate(["relevant", "judged_nonrelevant", "not_judged"])}
    print(f"max {mx_n}, writing {n}: {counts}; keyed in {time.time() - t0:.0f} s", flush=True)

    write_rows(mx, out, tmp, shard_rows, rank, n)
    print(f"corpus.f16 written in {time.time() - t0:.0f} s", flush=True)
    write_texts(d, out, tmp, codes, rank, n)
    os.replace(f"{out}/corpus.f16.tmp", f"{out}/corpus.f16")
    os.replace(f"{out}/corpus.tsv.tmp", f"{out}/corpus.tsv")
    shutil.rmtree(tmp)
    sk = keys[order]
    meta = {"n": n, "max": mx_n, "s": s, "subset_fraction": frac, "every_passage": every, "key_limit": limit,
            "collection": a.collection, "selection": selection, "judged": len(judged), "counts": counts,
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
