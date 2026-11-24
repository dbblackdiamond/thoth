#!/usr/bin/env python3
"""Single-vector embeddings of MS MARCO v2 passages and queries with mixedbread-ai/mxbai-embed-large-v1
(thoth-ng-nre.10: the single-vector and hybrid arms beside the owner's ColBERTv2 token embeddings).

usage: msmarco-v2-mxbai.py MSMARCO_DIR OUT_DIR [--docs N | --all] [--shards A-B] [--queries-only]

Passages come from the ColBERTv2 selection (MSMARCO_DIR/colbertv2_fp16_40m/selection/pids_SS.txt, shard
SS = passages of msmarco_v2_passage/msmarco_passage_SS.gz), narrowed to a nested subset of about N
passages: every passage judged in the dev, TREC DL 2021 and 2022 qrels, plus each other selected passage
whose pid hashes below one fraction. This is what nre.10's corpora are drawn from, not a corpus itself:
those keep only the relevant passages (grade >= 1) at every size and sample all others, judged
non-relevant ones included, at the full collection's rate, since the judged passages are the pooled top
results of many systems (hard negatives) and the 40M selection already holds them 3.5x over. --docs 10e6
covers such corpora up to 9.97M passages (thoth-ng-nre.10 notes).
--all embeds every passage of msmarco_passage_SS.gz instead (138,364,198, about 2M a shard;
thoth-ng-loc3), so a corpus of any size up to the whole collection needs no embedding run again.
Per shard SS, in OUT_DIR:
  emb_SS.f16     raw little-endian fp16, row-major [n, 1024], L2-normalized (cosine = dot)
  pids_SS.txt    the n pids, in the same order (file order)
  shard_SS.json  counts and settings; written last, so its presence marks the shard complete (reruns skip it;
                 one OUT_DIR holds one subset: the same --docs fraction, or --all)
Queries (dev, 2021, 2022), with the model's query prompt: queries_NAME.f16 [n, 1024] and
queries_NAME.tsv (qid<TAB>text) in the same order. Always written (cheap), also with --queries-only.

Needs a CUDA GPU and a venv with torch, transformers and numpy (tested: torch 2.5.1+cu124,
transformers 4.46.3). TOKEN_BUDGET (env, default 32768) caps the padded tokens per GPU batch.
MSMARCO_DIR is only read; run with python -I from outside it.
"""
import argparse
import glob
import hashlib
import json
import os
import subprocess
import sys
import time

import numpy as np
import torch
from transformers import AutoModel, AutoTokenizer

REPO = "mixedbread-ai/mxbai-embed-large-v1"
DIM = 1024
MAX_LEN = 512
QUERY_PROMPT = "Represent this sentence for searching relevant passages: "  # passages get none
QRELS = ["passv2_dev_qrels.tsv", "2021.qrels.pass.final.txt", "2022.qrels.pass.withDupes.txt"]
QUERIES = {"dev": "passv2_dev_queries.tsv", "2021": "2021_queries.tsv", "2022": "2022_queries.tsv"}
SEL = "colbertv2_fp16_40m"
CHUNK = 16384  # passages tokenized and length-sorted together
TOKEN_BUDGET = int(os.environ.get("TOKEN_BUDGET", 32768))
HEAD = b'{"pid": "'


def unit(pid):
    """A pid's place in [0, 1): the subset keeps it when below the fraction."""
    return int.from_bytes(hashlib.blake2b(pid.encode(), digest_size=8).digest(), "little") / 2**64


def judged_pids(d):
    pids = set()
    for name in QRELS:
        with open(f"{d}/{name}") as f:
            pids.update(line.split()[2] for line in f if line.strip())
    return pids


def embed(model, tok, texts, dev):
    """L2-normalized CLS embeddings (fp16) of texts, in input order."""
    ids = tok(texts, truncation=True, max_length=MAX_LEN)["input_ids"]
    lens = np.array([len(x) for x in ids])
    order = np.argsort(-lens, kind="stable")
    out = np.empty((len(texts), DIM), dtype=np.float16)
    b = 0
    while b < len(order):
        width = int(lens[order[b]])  # longest first, so the batch's padded width
        e = min(len(order), b + max(1, TOKEN_BUDGET // width))
        idx = order[b:e]
        batch = tok.pad({"input_ids": [ids[i] for i in idx]}, return_tensors="pt").to(dev)
        with torch.inference_mode():
            cls = model(**batch).last_hidden_state[:, 0]
            out[idx] = torch.nn.functional.normalize(cls.float(), dim=1).half().cpu().numpy()
        b = e
    return out


def selected(d, shard, keep):
    """(pid, passage) of the shard's selected passages that `keep` accepts, in file order; with
    `keep` None, every passage of the shard."""
    want = None
    if keep is not None:
        with open(f"{d}/{SEL}/selection/pids_{shard:02d}.txt") as f:
            want = {p for p in (line.strip() for line in f) if p and keep(p)}
    found = 0
    z = subprocess.Popen(["pigz", "-dc", f"{d}/msmarco_v2_passage/msmarco_passage_{shard:02d}.gz"],
                         stdout=subprocess.PIPE, bufsize=1 << 20)
    for line in z.stdout:
        assert line.startswith(HEAD), line[:40]
        pid = line[len(HEAD):line.index(b'"', len(HEAD))].decode()
        if want is None or pid in want:
            found += 1
            yield pid, json.loads(line)["passage"]
    if z.wait() != 0:
        sys.exit(f"shard {shard:02d}: pigz failed")
    assert want is None or found == len(want), f"shard {shard:02d}: found {found} of {len(want)} pids"


def write_atomic(path, write):
    with open(path + ".tmp", "wb") as f:
        write(f)
    os.replace(path + ".tmp", path)


def encode_shard(d, out, shard, keep, fraction, model, tok, dev):
    final = f"{out}/shard_{shard:02d}.json"
    source = "selection" if keep is not None else "all"
    if os.path.exists(final):
        done = json.load(open(final))
        done = (done.get("passages", "selection"), done["subset_fraction"])
        if done != (source, fraction):
            sys.exit(f"shard {shard:02d}: OUT_DIR holds the subset {done}, not {(source, fraction)}")
        print(f"shard {shard:02d}: complete, skipped", flush=True)
        return
    t0 = time.time()
    pids, texts = [], []
    emb = f"{out}/emb_{shard:02d}.f16"
    # Rows go to disk chunk by chunk: a whole shard (--all) is ~4 GB of them.
    with open(emb + ".tmp", "wb") as f:
        for pid, text in selected(d, shard, keep):
            pids.append(pid)
            texts.append(text)
            if len(texts) == CHUNK:
                f.write(embed(model, tok, texts, dev).astype("<f2").tobytes())
                texts = []
                print(f"shard {shard:02d}: {len(pids)} passages, {len(pids) / (time.time() - t0):.0f} p/s", flush=True)
        if texts:
            f.write(embed(model, tok, texts, dev).astype("<f2").tobytes())
    assert os.path.getsize(emb + ".tmp") == len(pids) * DIM * 2, f"shard {shard:02d}: short write"
    os.replace(emb + ".tmp", emb)
    write_atomic(f"{out}/pids_{shard:02d}.txt", lambda f: f.write("".join(p + "\n" for p in pids).encode()))
    meta = {"shard": shard, "model": REPO, "dim": DIM, "dtype": "float16", "pooling": "cls",
            "normalized": True, "max_len": MAX_LEN, "passages": source, "subset_fraction": fraction,
            "n_passages": len(pids), "pids": f"pids_{shard:02d}.txt",
            "seconds": round(time.time() - t0, 1)}
    write_atomic(final, lambda f: f.write(json.dumps(meta, indent=1).encode()))
    print(f"shard {shard:02d}: complete {meta}", flush=True)


def encode_queries(d, out, model, tok, dev):
    for name, path in QUERIES.items():
        with open(f"{d}/{path}", newline="") as f:
            rows = [line.rstrip("\r\n").split("\t", 1) for line in f if line.strip()]
        emb = embed(model, tok, [QUERY_PROMPT + text.strip() for _, text in rows], dev)
        write_atomic(f"{out}/queries_{name}.f16", lambda f: f.write(emb.astype("<f2").tobytes()))
        write_atomic(f"{out}/queries_{name}.tsv",
                     lambda f: f.write("".join(f"{q}\t{t.strip()}\n" for q, t in rows).encode()))
        print(f"queries {name}: {len(rows)}", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("msmarco_dir")
    ap.add_argument("out_dir")
    ap.add_argument("--docs", type=float, default=0, help="subset size, e.g. 10e6 (default: the whole selection)")
    ap.add_argument("--all", action="store_true", help="every passage, not only the ColBERTv2 selection")
    ap.add_argument("--shards", default="0-69")
    ap.add_argument("--queries-only", action="store_true")
    a = ap.parse_args()
    if a.all and a.docs:
        ap.error("--all and --docs exclude each other")
    d, out = a.msmarco_dir, a.out_dir
    os.makedirs(out, exist_ok=True)
    if not torch.cuda.is_available():
        sys.exit("no CUDA GPU")
    dev = "cuda"
    tok = AutoTokenizer.from_pretrained(REPO)
    model = AutoModel.from_pretrained(REPO, torch_dtype=torch.float16).to(dev).eval()
    encode_queries(d, out, model, tok, dev)
    if a.queries_only:
        return
    if a.all:
        fraction, keep = 1.0, None
        print("every passage of msmarco_v2_passage", flush=True)
    else:
        judged = judged_pids(d)
        total = sum(json.load(open(p))["n_passages"] for p in glob.glob(f"{d}/{SEL}/shard_*.json"))
        fraction = 1.0 if not a.docs else min(1.0, max(0.0, (a.docs - len(judged)) / (total - len(judged))))
        print(f"{len(judged)} judged of {total} selected; others kept below {fraction:.6f}", flush=True)
        keep = lambda p: p in judged or unit(p) < fraction  # noqa: E731
    lo, hi = (int(x) for x in a.shards.split("-"))
    for shard in range(lo, hi + 1):
        encode_shard(d, out, shard, keep, fraction, model, tok, dev)


if __name__ == "__main__":
    main()
