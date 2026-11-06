"""Fetch a slice of Cohere's Wikipedia 2023-11 embed-multilingual-v3 embeddings (thoth-ng-mk3)
and convert it to flat little-endian f32 files for thoth-bench (`thoth_bench::vectors`).

Source: https://huggingface.co/datasets/CohereLabs/wikipedia-2023-11-embed-multilingual-v3
(1024 dims, float32, unit norm; 41.5M English rows in 415 parquet files of 100k rows, 247M rows
in all languages). Files are taken in listing order, language by language, so a multi-language
slice is ordered by language.

Writes to OUT:
- base.fbin: the first ROWS rows. Header u32 rows, u32 dims (little-endian), then rows x dims f32.
- queries.fbin: QUERIES rows sampled (seed 0) from file QUERY_FILE of the first language, which
  the base skips: the 10M English slice and a 100M multi-language one share base prefix and queries.
- progress.txt: one line per converted parquet file, "<path> <rows>", so a rerun resumes.
Each parquet file is downloaded to OUT/parquet/, converted, then deleted: peak disk use is the
output plus one ~210 MB file. 10M rows take 41 GB.

Ground truth is computed by thoth-bench afterwards (examples/vector_truth.rs).

`text` mode, after the vectors: the text columns (_id, url, title, text) of the same rows, read
over HTTP without the emb column (huggingface_hub), BEIR-style, one JSON object per line:
- corpus.jsonl: one line per row of base.fbin, in its order (line i is row i).
- queries.jsonl: one line per row of queries.fbin, in its order.
- text-progress.txt: "<path> <rows> <corpus.jsonl bytes>" per file, so a rerun resumes.

Usage, with pyarrow and numpy (and huggingface_hub for text) in a venv outside the repository:
  python3 -I -m venv OUT/venv && OUT/venv/bin/pip install pyarrow numpy huggingface_hub
  OUT/venv/bin/python -I thoth-bench/scripts/fetch-cohere-wiki.py OUT [ROWS] [LANGS] [MAX_FILES]
  OUT/venv/bin/python -I thoth-bench/scripts/fetch-cohere-wiki.py OUT text [WORKERS]
ROWS defaults to 10000000, LANGS to "en" (comma-separated, e.g. "en,de,fr,es,it" for 100M), and
MAX_FILES bounds one run (default: no bound); rerun to continue. WORKERS (default 4) files are
read at once.
"""
import json
import os
import struct
import sys
import urllib.request

import numpy as np
import pyarrow.parquet as pq

REPO = "CohereLabs/wikipedia-2023-11-embed-multilingual-v3"
DIMS = 1024
QUERIES = 1000
# The first language's file held out for queries: file 0100, the one after the 10M English slice.
QUERY_FILE = 100


def files(lang):
    url = f"https://huggingface.co/api/datasets/{REPO}/tree/main/{lang}"
    with urllib.request.urlopen(url) as r:
        return sorted(x["path"] for x in json.load(r) if x["path"].endswith(".parquet"))


def fetch(path, out):
    local = os.path.join(out, "parquet", os.path.basename(path))
    tmp = local + ".part"
    url = f"https://huggingface.co/datasets/{REPO}/resolve/main/{path}"
    urllib.request.urlretrieve(url, tmp)
    os.replace(tmp, local)
    return local


def embeddings(local):
    """The file's `emb` column as an (n, DIMS) little-endian f32 array."""
    col = pq.read_table(local, columns=["emb"]).column("emb").combine_chunks()
    flat = col.flatten().to_numpy()
    assert len(flat) == len(col) * DIMS, f"{local}: rows are not all {DIMS} dims"
    return flat.astype("<f4", copy=False).reshape(len(col), DIMS)


def header(f, rows):
    f.seek(0)
    f.write(struct.pack("<II", rows, DIMS))


def query_pick(rows):
    """Which rows of the held-out file are the queries (seed 0)."""
    return np.sort(np.random.default_rng(0).choice(rows, QUERIES, replace=False))


def jsonl(rows):
    return b"".join(json.dumps(r, ensure_ascii=False).encode() + b"\n" for r in rows)


def text(out, workers):
    from concurrent.futures import ThreadPoolExecutor

    from huggingface_hub import HfFileSystem

    hf = HfFileSystem()

    def read(path, n):
        cols = ["_id", "url", "title", "text"]
        t = pq.read_table(f"datasets/{REPO}/{path}", columns=cols, filesystem=hf)
        return t.slice(0, n).to_pylist()

    base = [(p, int(n)) for p, n in (line.split() for line in open(os.path.join(out, "progress.txt")))]
    tprog = os.path.join(out, "text-progress.txt")
    done = [line.split() for line in open(tprog)] if os.path.exists(tprog) else []
    assert [d[0] for d in done] == [p for p, _ in base[: len(done)]], "text-progress.txt is not a prefix of progress.txt"
    corpus = os.path.join(out, "corpus.jsonl")
    with open(corpus, "r+b" if os.path.exists(corpus) else "w+b") as f, open(tprog, "a") as tp:
        # Drop lines of a file whose write did not finish.
        f.truncate(int(done[-1][2]) if done else 0)
        f.seek(0, os.SEEK_END)
        todo = base[len(done) :]
        with ThreadPoolExecutor(workers) as ex:
            for (path, n), rows in zip(todo, ex.map(lambda b: read(*b), todo)):
                assert len(rows) == n, f"{path}: {len(rows)} text rows, {n} vectors"
                f.write(jsonl(rows))
                f.flush()
                os.fsync(f.fileno())
                tp.write(f"{path} {n} {f.tell()}\n")
                tp.flush()
                print(f"{path}: {n} rows, {f.tell()} bytes")
    qfile = os.path.join(out, "queries.jsonl")
    if not os.path.exists(qfile):
        # The held-out file is file QUERY_FILE of the slice's first language, as for queries.fbin.
        held = files(base[0][0].split("/")[0])[QUERY_FILE]
        rows = read(held, None)
        with open(qfile + ".part", "wb") as q:
            q.write(jsonl(rows[i] for i in query_pick(len(rows))))
        os.replace(qfile + ".part", qfile)
        print(f"queries: {QUERIES} rows of {held}")


def main():
    out = sys.argv[1]
    if len(sys.argv) > 2 and sys.argv[2] == "text":
        return text(out, int(sys.argv[3]) if len(sys.argv) > 3 else 4)
    want = int(sys.argv[2]) if len(sys.argv) > 2 else 10_000_000
    langs = (sys.argv[3] if len(sys.argv) > 3 else "en").split(",")
    budget = int(sys.argv[4]) if len(sys.argv) > 4 else None
    os.makedirs(os.path.join(out, "parquet"), exist_ok=True)
    progress = os.path.join(out, "progress.txt")
    done = {}
    if os.path.exists(progress):
        for line in open(progress):
            path, rows = line.split()
            done[path] = int(rows)
    rows = sum(done.values())
    base = os.path.join(out, "base.fbin")
    with open(base, "r+b" if os.path.exists(base) else "w+b") as f:
        # Drop rows of a file whose conversion did not finish.
        f.truncate(8 + rows * DIMS * 4)
        header(f, rows)
        listing = [p for lang in langs for p in files(lang)]
        held = files(langs[0])[QUERY_FILE]
        rest = [p for p in listing if p not in done and p != held]
        for path in rest:
            if rows >= want:
                break
            if budget is not None and budget <= 0:
                print(f"stopped at {rows} rows; rerun to continue")
                return
            local = fetch(path, out)
            e = embeddings(local)[: want - rows]
            f.seek(0, os.SEEK_END)
            f.write(e.tobytes())
            rows += len(e)
            header(f, rows)
            f.flush()
            os.fsync(f.fileno())
            with open(progress, "a") as p:
                p.write(f"{path} {len(e)}\n")
            os.remove(local)
            if budget is not None:
                budget -= 1
            norms = np.linalg.norm(e, axis=1)
            print(f"{path}: {len(e)} rows, {rows} in all, norm {norms.min():.4f}..{norms.max():.4f}")
    qfile = os.path.join(out, "queries.fbin")
    if rows >= want and not os.path.exists(qfile):
        # shortcut: queries come from one file of the first language, when a slice spans several
        # languages, sample them across the languages instead.
        local = fetch(held, out)
        e = embeddings(local)
        pick = query_pick(len(e))
        with open(qfile + ".part", "wb") as q:
            header(q, QUERIES)
            q.write(e[pick].tobytes())
        os.replace(qfile + ".part", qfile)
        os.remove(local)
        print(f"queries: {QUERIES} rows of {held}")


if __name__ == "__main__":
    main()
