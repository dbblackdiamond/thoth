#!/usr/bin/env python3
"""An nre.10 MS MARCO corpus as a real set of the api workload (thoth-bench README, "api" and "Real data").

usage: msmarco-api-set.py CORPUS_DIR MXBAI_DIR OUT_DIR --docs N [--queries dev|2021|2022]
       msmarco-api-set.py --self-check

CORPUS_DIR is nre10-corpus.py's output (corpus.tsv `pid<TAB>text`, corpus.f16 raw little-endian fp16 [n, 1024]
in the same nested order, corpus.json), MXBAI_DIR msmarco-v2-mxbai.py's (queries_SET.tsv `qid<TAB>text` and
queries_SET.f16, same order). For the corpus's first N passages (the corpus of size N) it writes, in OUT_DIR:
  base.fbin      u32 rows, u32 dims, then f32 rows: corpus.f16's first N rows
  queries.fbin   the same layout: every row of queries_SET.f16
  corpus.jsonl   line i: {"_id": pid, "title": "", "text": passage i}; the bench indexes "\n" + text
  queries.jsonl  line i: {"_id": qid, "title": query i, "text": ""}; the bench's text query is the title
OUT_DIR must be new or empty, and outside both inputs: a stale gt-ip-k10-*.ibin would judge the recall
against the wrong rows. Each file is written as NAME.tmp and renamed, streamed (at 9.97M passages base.fbin
is 41 GB). Checks: the f16 files are whole rows of 1024 dims, the tsvs have as many lines as their rows
(corpus.tsv at least N), every value is finite, every query has text, corpus.json's n (when present) is
corpus.f16's rows, no corpus.jsonl line is over the bench's 1 MiB. Needs numpy.
The inputs are untrusted: run with python3 -I from outside them.
"""
import argparse
import json
import os
import sys

import numpy as np

DIM = 1024
CHUNK = 65536  # rows converted at a time: 128 MiB of f16
MAX_LINE = 1 << 20  # the bench's longest corpus.jsonl line (soak.rs MAX_LINE_BYTES)


def fail(msg):
    raise SystemExit(f"msmarco-api-set: {msg}")


def f16_rows(path, dim):
    size = os.path.getsize(path)
    if size % (dim * 2):
        fail(f"{path}: {size} bytes is not whole rows of {dim} fp16")
    return size // (dim * 2)


def write_fbin(src, rows, dim, dst):
    """The first `rows` rows of fp16 file `src` as fbin `dst`, CHUNK rows at a time."""
    with open(src, "rb") as f, open(dst + ".tmp", "wb") as out:
        out.write(np.array([rows, dim], dtype="<u4").tobytes())
        for at in range(0, rows, CHUNK):
            n = min(CHUNK, rows - at)
            buf = f.read(n * dim * 2)
            if len(buf) != n * dim * 2:
                fail(f"{src}: short read at row {at}")
            x = np.frombuffer(buf, dtype="<f2").reshape(n, dim).astype("<f4")
            bad = ~np.isfinite(x).all(axis=1)
            if bad.any():
                fail(f"{src}: row {at + int(np.argmax(bad))} is not finite")
            out.write(x.tobytes())
    os.replace(dst + ".tmp", dst)


def write_jsonl(src, rows, dst, row, at_least=False):
    """`rows` lines of tsv `src` (`id<TAB>text`) as jsonl `dst`, each line row(id, text)."""
    n = 0
    with open(src, encoding="utf-8", newline="\n") as f, open(dst + ".tmp", "w", encoding="utf-8") as out:
        for n, line in enumerate(f, 1):
            if n > rows:
                if at_least:
                    break
                fail(f"{src}: more than {rows} lines, the rows of its vectors")
            if not line.endswith("\n") or "\t" not in line:
                fail(f"{src} line {n}: not `id<TAB>text` ending in a newline")
            ident, text = line[:-1].split("\t", 1)
            if not ident or not text.strip():
                fail(f"{src} line {n}: an empty id or text")
            j = json.dumps(row(ident, text), ensure_ascii=False) + "\n"
            if len(j.encode()) > MAX_LINE:
                fail(f"{src} line {n}: its json line is over {MAX_LINE} bytes, the bench's limit")
            out.write(j)
    if n < rows:
        fail(f"{src}: {n} lines for {rows} rows")
    os.replace(dst + ".tmp", dst)


def inside(path, dirs):
    p = os.path.realpath(path)
    return any(os.path.commonpath([p, os.path.realpath(d)]) == os.path.realpath(d) for d in dirs)


def convert(corpus_dir, mxbai_dir, out_dir, docs, queries="dev", dim=DIM, log=print):
    c = lambda name: os.path.join(corpus_dir, name)  # noqa: E731
    q = lambda ext: os.path.join(mxbai_dir, f"queries_{queries}.{ext}")  # noqa: E731
    if inside(out_dir, [corpus_dir, mxbai_dir]):
        fail(f"{out_dir} is inside an input directory: the inputs are only read")
    if os.path.exists(out_dir) and os.listdir(out_dir):
        fail(f"{out_dir} is not empty: give a new directory")
    n = f16_rows(c("corpus.f16"), dim)
    if os.path.exists(c("corpus.json")):
        meta = json.load(open(c("corpus.json")))
        if meta.get("n") != n:
            fail(f"corpus.json says n = {meta.get('n')}, corpus.f16 holds {n} rows: an incomplete corpus?")
    else:
        log(f"note: no {c('corpus.json')} (nre10-corpus.py writes it last, marking a complete corpus)")
    if not 0 < docs <= n:
        fail(f"--docs {docs}: corpus.f16 has {n} rows")
    nq = f16_rows(q("f16"), dim)
    if nq < 100:
        fail(f"{q('f16')}: {nq} queries, the recall needs 100")
    os.makedirs(out_dir, exist_ok=True)
    o = lambda name: os.path.join(out_dir, name)  # noqa: E731
    write_jsonl(q("tsv"), nq, o("queries.jsonl"), lambda i, t: {"_id": i, "title": t, "text": ""})
    write_fbin(q("f16"), nq, dim, o("queries.fbin"))
    log(f"queries: {nq} of {queries}")
    write_jsonl(c("corpus.tsv"), docs, o("corpus.jsonl"), lambda i, t: {"_id": i, "title": "", "text": t},
                at_least=True)
    write_fbin(c("corpus.f16"), docs, dim, o("base.fbin"))
    log(f"base: {docs} of {n} passages, {dim} dims -> {out_dir}")


def self_check():
    import tempfile

    rng = np.random.default_rng(7)
    with tempfile.TemporaryDirectory() as t:
        cd, md = os.path.join(t, "corpus"), os.path.join(t, "mxbai")
        os.makedirs(cd)
        os.makedirs(md)
        dim, n, nq = 8, 300, 120
        rows = rng.standard_normal((n, dim)).astype("<f2")
        qrows = rng.standard_normal((nq, dim)).astype("<f2")
        rows.tofile(f"{cd}/corpus.f16")
        qrows.tofile(f"{md}/queries_dev.f16")
        with open(f"{cd}/corpus.tsv", "w") as f:
            f.writelines(f"msmarco_passage_00_{i}\tpassage {i} \"quoted\" é\n" for i in range(n))
        with open(f"{md}/queries_dev.tsv", "w") as f:
            f.writelines(f"{1000 + i}\tquery {i}\n" for i in range(nq))
        json.dump({"n": n}, open(f"{cd}/corpus.json", "w"))
        out = os.path.join(t, "out")
        convert(cd, md, out, 200, dim=dim, log=lambda _: None)
        h = np.fromfile(f"{out}/base.fbin", dtype="<u4", count=2)
        assert list(h) == [200, dim], h
        base = np.fromfile(f"{out}/base.fbin", dtype="<f4", offset=8).reshape(200, dim)
        assert (base == rows[:200].astype("<f4")).all()
        qb = np.fromfile(f"{out}/queries.fbin", dtype="<f4", offset=8).reshape(nq, dim)
        assert (qb == qrows.astype("<f4")).all()
        cl = open(f"{out}/corpus.jsonl", encoding="utf-8").read().splitlines()
        assert len(cl) == 200 and json.loads(cl[199]) == {"_id": "msmarco_passage_00_199", "title": "",
                                                           "text": "passage 199 \"quoted\" é"}, cl[199]
        ql = [json.loads(x) for x in open(f"{out}/queries.jsonl")]
        assert len(ql) == nq and ql[5] == {"_id": "1005", "title": "query 5", "text": ""}
        assert not [p for p in os.listdir(out) if p.endswith(".tmp")]

        def refused(why, **kw):
            args = {"corpus_dir": cd, "mxbai_dir": md, "out_dir": os.path.join(t, why), "docs": 200, "dim": dim}
            args.update(kw)
            try:
                convert(**args, log=lambda _: None)
            except SystemExit:
                return
            raise AssertionError(f"not refused: {why}")

        refused("non-empty out", out_dir=out)
        refused("out inside input", out_dir=os.path.join(cd, "out"))
        refused("too many docs", docs=n + 1)
        json.dump({"n": n + 1}, open(f"{cd}/corpus.json", "w"))
        refused("corpus.json disagrees")
        os.remove(f"{cd}/corpus.json")
        with open(f"{md}/queries_dev.tsv", "a") as f:
            f.write("9999\tone query too many\n")
        refused("tsv longer than its rows")
        qrows.tofile(f"{md}/queries_dev.f16")
        with open(f"{md}/queries_dev.tsv", "w") as f:
            f.writelines(f"{1000 + i}\t{'  ' if i == 3 else 'q'}\n" for i in range(nq))
        refused("blank query")
        with open(f"{md}/queries_dev.tsv", "w") as f:
            f.writelines(f"{1000 + i}\tq\n" for i in range(nq))
        bad = rows.copy()
        bad[150, 2] = np.nan
        bad.tofile(f"{cd}/corpus.f16")
        refused("a NaN row")
        convert(cd, md, os.path.join(t, "nan past docs"), 100, dim=dim, log=lambda _: None)
        rows.tofile(f"{cd}/corpus.f16")
        with open(f"{cd}/corpus.f16", "ab") as f:
            f.write(b"\0")
        refused("partial row")
        rows.tofile(f"{cd}/corpus.f16")
        with open(f"{cd}/corpus.tsv", "w") as f:
            f.writelines(f"p{i}\tt\n" for i in range(150))
        refused("short corpus.tsv")
    print("self-check ok")


def main():
    if sys.argv[1:] == ["--self-check"]:
        return self_check()
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("corpus_dir")
    ap.add_argument("mxbai_dir")
    ap.add_argument("out_dir")
    ap.add_argument("--docs", type=lambda s: int(float(s)), required=True, help="N, e.g. 1e6")
    ap.add_argument("--queries", choices=["dev", "2021", "2022"], default="dev")
    a = ap.parse_args()
    convert(a.corpus_dir, a.mxbai_dir, a.out_dir, a.docs, a.queries)


if __name__ == "__main__":
    main()
