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

Usage, with pyarrow and numpy in a venv outside the repository:
  python3 -I -m venv OUT/venv && OUT/venv/bin/pip install pyarrow numpy
  OUT/venv/bin/python -I thoth-bench/scripts/fetch-cohere-wiki.py OUT [ROWS] [LANGS] [MAX_FILES]
ROWS defaults to 10000000, LANGS to "en" (comma-separated, e.g. "en,de,fr,es,it" for 100M), and
MAX_FILES bounds one run (default: no bound); rerun to continue.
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


def main():
    out = sys.argv[1]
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
        pick = np.sort(np.random.default_rng(0).choice(len(e), QUERIES, replace=False))
        with open(qfile + ".part", "wb") as q:
            header(q, QUERIES)
            q.write(e[pick].tobytes())
        os.replace(qfile + ".part", qfile)
        os.remove(local)
        print(f"queries: {QUERIES} rows of {held}")


if __name__ == "__main__":
    main()
