#!/usr/bin/env python3
"""Offline arms of thoth-ng-nre.10 in one GPU pass: exhaustive ColBERT, MaxSim rescores of thoth's runs, exact mxbai.

usage: nre10-colbert.py MSMARCO_DIR CORPUS_DIR MXBAI_DIR OUT_DIR [--device cuda] [--sizes ...] [--tokens 8192]

CORPUS_DIR is nre10-corpus.py's; the corpus of size N is the first N passages of corpus.tsv / corpus.f16. Sizes
default to corpus.json's. The judged queries of each set (dev, dl21, dl22: the rows of MXBAI_DIR/queries_*.tsv
that the qrels judge) are scored. In OUT_DIR:
  (a) colbert_queries_<set>.f16 [nq, 32, 128] fp16 + colbert_queries_<set>.qids: the queries by colbert-ai's
      query path of colbert-ir/colbertv2.0 (". " + text, [Q] marker at position 1, [MASK] pads to 32 tokens not
      attended to, BERT -> linear 768x128 -> L2 normalize, all 32 rows). Reused when present for the same qids.
  (d) runs/mxbai-exact.<N>.<set>.trec: exact dot-product top 1000 of the mxbai rows of corpus.f16.
  (b) runs/colbert.<N>.<set>.trec: exhaustive MaxSim top 1000 over the corpus, from one sequential read of the
      ColBERT token rows (MSMARCO_DIR/colbertv2_fp16_40m: emb_SS.f16 rows, doclens_SS.npy, selection/pids_SS.txt).
  (c) runs/<arm>+maxsim<W>.<N>.<set>.trec for each thoth run runs/<arm>.<N>.<set>.trec found (relevance.rs) and
      W in 100, 1000: its first W re-ordered by exact MaxSim (the scores of (b)'s pass, so the same computation
      as thoth's nre.7 rescore), then the rest in their order. Scores: MaxSim for the first W, then decreasing.
MaxSim(q, d) = sum over q's 32 rows of the max over d's rows of their dot product.
--tokens caps the padded document rows scored per step (the score tensor is 32 * queries * tokens fp16).
--device cpu runs anywhere (fp32), for tests. MSMARCO_DIR is only read: run with python -I from outside it.
"""
import argparse
import glob
import json
import os
import queue
import re
import threading
import time

import numpy as np

# The score tensors change shape every step: without this, --tokens 8192 runs out of an 8 GB GPU.
os.environ.setdefault("PYTORCH_CUDA_ALLOC_CONF", "expandable_segments:True")
import torch  # noqa: E402

SETS = [("dev", "dev", "passv2_dev_qrels.tsv"), ("dl21", "2021", "2021.qrels.pass.final.txt"),
        ("dl22", "2022", "2022.qrels.pass.withDupes.txt")]
ARMS = ["bm25", "vector", "hybrid"]
WINDOWS = [100, 1000]
K = 1000
SEL = "colbertv2_fp16_40m"
REPO = "colbert-ir/colbertv2.0"
QLEN, DIM, MXDIM = 32, 128, 1024
Q_MARKER, MASK = 1, 103  # [unused0], [MASK] of bert-base-uncased
SHARD_PASSAGES = 32768  # ColBERT passages read per chunk (~0.5 GB of rows)


def log(msg):
    print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)


def write_atomic(path, data):
    with open(path + ".tmp", "wb") as f:
        f.write(data)
    os.replace(path + ".tmp", path)


def judged_queries(msmarco, mxbai):
    """[(set, qids, texts, mxbai rows)] of the judged queries, in MXBAI_DIR's row order."""
    out = []
    for name, mx, qrels in SETS:
        with open(f"{msmarco}/{qrels}") as f:
            judged = {p[0] for p in (line.split() for line in f) if len(p) >= 4}
        with open(f"{mxbai}/queries_{mx}.tsv") as f:
            rows = [line.rstrip("\r\n").split("\t", 1) for line in f if line.strip()]
        vec = np.fromfile(f"{mxbai}/queries_{mx}.f16", dtype="<f2").reshape(len(rows), MXDIM)
        keep = [i for i, (q, _) in enumerate(rows) if q in judged]
        out.append((name, [rows[i][0] for i in keep], [rows[i][1].strip() for i in keep], vec[keep]))
    return out


def query_ids(tok, texts):
    """colbert-ai's QueryTokenizer.tensorize for colbertv2.0: (ids, attention mask), int64 [n, 32]."""
    cls, sep = tok.token_to_id("[CLS]"), tok.token_to_id("[SEP]")
    ids = np.full((len(texts), QLEN), MASK, dtype=np.int64)
    att = np.zeros((len(texts), QLEN), dtype=np.int64)
    for i, t in enumerate(texts):
        e = tok.encode(". " + t).ids
        assert e[0] == cls and e[-1] == sep, e[:3]
        if len(e) > QLEN:
            e = e[:QLEN - 1] + [sep]
        ids[i, :len(e)] = e
        att[i, :len(e)] = 1
    ids[:, 1] = Q_MARKER
    return ids, att


def encode_queries(sets, out, dev):
    """(a): the ColBERT query rows of each set, [nq, 32, 128], cached in OUT_DIR."""
    enc, model = {}, None
    for name, qids, texts, _ in sets:
        path = f"{out}/colbert_queries_{name}"
        if os.path.exists(path + ".f16") and os.path.exists(path + ".qids"):
            with open(path + ".qids") as f:
                if f.read().split() == qids:
                    enc[name] = np.fromfile(path + ".f16", dtype="<f2").reshape(len(qids), QLEN, DIM)
                    log(f"queries {name}: {len(qids)} cached")
                    continue
        if model is None:
            model = load_encoder(dev)
        tok, bert, linear = model
        ids, att = query_ids(tok, texts)
        rows = []
        with torch.inference_mode(), torch.autocast(dev, dtype=torch.float16, enabled=dev == "cuda"):
            for b in range(0, len(texts), 256):
                i = torch.from_numpy(ids[b:b + 256]).to(dev)
                m = torch.from_numpy(att[b:b + 256]).to(dev)
                h = linear(bert(input_ids=i, attention_mask=m).last_hidden_state)
                rows.append(torch.nn.functional.normalize(h.float(), dim=2).half().cpu().numpy())
        enc[name] = np.concatenate(rows) if rows else np.empty((0, QLEN, DIM), dtype=np.float16)
        write_atomic(path + ".f16", enc[name].astype("<f2").tobytes())
        write_atomic(path + ".qids", "".join(q + "\n" for q in qids).encode())
        log(f"queries {name}: {len(qids)} encoded")
    return enc


def load_encoder(dev):
    """The owner's ColBERT model code, mirrored: BERT without pooler + linear 768 -> 128."""
    from huggingface_hub import hf_hub_download
    from safetensors.torch import load_file
    from tokenizers import Tokenizer
    from transformers import BertConfig, BertModel
    tok = Tokenizer.from_file(hf_hub_download(REPO, "tokenizer.json"))
    tok.no_padding()
    tok.no_truncation()
    bert = BertModel(BertConfig.from_pretrained(REPO), add_pooling_layer=False)
    sd = load_file(hf_hub_download(REPO, "model.safetensors"))
    r = bert.load_state_dict({k[5:]: v for k, v in sd.items() if k.startswith("bert.")}, strict=False)
    odd = [k for k in r.missing_keys + r.unexpected_keys if not k.startswith("pooler.") and "position_ids" not in k]
    assert not odd, f"state dict mismatch: {odd}"
    linear = torch.nn.Linear(768, DIM, bias=False)
    linear.weight.data.copy_(sd["linear.weight"])
    return tok, bert.to(dev).eval(), linear.to(dev).eval()


class TopK:
    """Running top K (score, corpus rank) per query for each size."""

    def __init__(self, nq, sizes, dev):
        self.best = {n: (torch.full((nq, K), -float("inf"), device=dev),
                         torch.full((nq, K), -1, dtype=torch.long, device=dev)) for n in sizes}

    def add(self, scores, ranks, rows=slice(None)):
        """scores [nq', P] float32 of corpus passages `ranks` [P] (a tensor), for queries `rows`."""
        least = int(ranks.min())
        for n, (bv, bi) in self.best.items():
            if least >= n:
                continue
            s = scores.masked_fill((ranks >= n)[None, :], -float("inf"))
            cv, cj = s.topk(min(K, s.shape[1]), dim=1)
            v = torch.cat([bv[rows], cv], 1)
            i = torch.cat([bi[rows], ranks[cj]], 1)
            top, j = v.topk(K, dim=1)
            bv[rows] = top
            bi[rows] = i.gather(1, j)

    def runs(self):
        """{size: [(scores, ranks) per query]}, -inf entries dropped."""
        out = {}
        for n, (bv, bi) in self.best.items():
            v, i = bv.cpu().numpy(), bi.cpu().numpy()
            out[n] = [(v[q][v[q] > -np.inf], i[q][v[q] > -np.inf]) for q in range(len(v))]
        return out


def write_trec(path, tag, qids, lists, pids):
    """lists[q] = (scores, ranks) best first."""
    with open(path + ".tmp", "w") as f:
        for qid, (sc, rk) in zip(qids, lists):
            f.write("".join(f"{qid} Q0 {pids[k]} {r + 1} {float(s):.6f} {tag}\n" for r, (s, k) in enumerate(zip(sc, rk))))
    os.replace(path + ".tmp", path)


def mxbai_exact(sets, corpus, sizes, runs, pids, dev):
    """(d): exact dot top K of the first N rows of corpus.f16, every size."""
    m = max(sizes)
    emb = np.memmap(f"{corpus}/corpus.f16", dtype="<f2", mode="r").reshape(-1, MXDIM)
    assert len(emb) >= m, f"corpus.f16 holds {len(emb)} rows, sizes go to {m}"
    dt = torch.float16 if dev == "cuda" else torch.float32
    q = torch.from_numpy(np.concatenate([s[3] for s in sets])).to(dev, dt)
    top = TopK(len(q), sizes, dev)
    t0 = time.time()
    for c in range(0, m, 262144):
        x = torch.from_numpy(np.array(emb[c:min(m, c + 262144)])).to(dev, dt)
        ranks = torch.arange(c, c + len(x), device=dev)
        for qa in range(0, len(q), 512):
            top.add((q[qa:qa + 512] @ x.T).float(), ranks, slice(qa, qa + 512))
    write_sets(sets, top.runs(), "mxbai-exact", runs, pids)
    log(f"mxbai exact over {m} in {time.time() - t0:.0f} s")


def write_sets(sets, by_size, tag, runs, pids):
    for n, lists in by_size.items():
        at = 0
        for name, qids, _, _ in sets:
            write_trec(f"{runs}/{tag}.{n}.{name}.trec", tag, qids, lists[at:at + len(qids)], pids)
            at += len(qids)


def read_run(path, rank_of):
    """{qid: corpus ranks [<= K] int64} in rank order (ranks, not pid strings: 36 runs of 4M lines)."""
    got = {}
    with open(path) as f:
        for line in f:
            p = line.split()
            if len(p) >= 6:
                assert p[2] in rank_of, f"{path}: {p[2]} is not in the corpus"
                got.setdefault(p[0], []).append((int(p[3]), rank_of[p[2]]))
    return {q: np.array([r for _, r in sorted(v)[:K]], dtype=np.int64) for q, v in got.items()}


def stream_plan(msmarco, rank_of, m):
    """Per ColBERT shard: (shard, doclens, row offsets, shard indices of corpus passages, their ranks).
    Corpus passages get ordinals in stream order; returns the plan and ord_of_rank [m]."""
    plan, ord_of_rank, o = [], np.full(m, -1, dtype=np.int64), 0
    for meta_path in sorted(glob.glob(f"{msmarco}/{SEL}/shard_*.json")):
        sh = int(re.fullmatch(r"shard_(\d+)\.json", os.path.basename(meta_path)).group(1))
        meta = json.load(open(meta_path))
        with open(f"{msmarco}/{SEL}/selection/pids_{sh:02d}.txt") as f:
            sp = [line.strip() for line in f if line.strip()]
        lens = np.load(f"{msmarco}/{SEL}/doclens_{sh:02d}.npy", allow_pickle=False).astype(np.int64)
        assert len(sp) == len(lens) == meta["n_passages"], f"shard {sh:02d}: pids/doclens/json disagree"
        assert lens.sum() == meta["n_vectors"], f"shard {sh:02d}: doclens sum {lens.sum()}"
        assert os.path.getsize(f"{msmarco}/{SEL}/emb_{sh:02d}.f16") == meta["n_vectors"] * DIM * 2, sh
        idx = np.array([i for i, p in enumerate(sp) if rank_of.get(p, m) < m], dtype=np.int64)
        ranks = np.array([rank_of[sp[i]] for i in idx], dtype=np.int64)
        ord_of_rank[ranks] = np.arange(o, o + len(idx))
        o += len(idx)
        offs = np.concatenate([[0], np.cumsum(lens)])
        plan.append((sh, lens, offs, idx, ranks))
    missing = int((ord_of_rank < 0).sum())
    assert not missing, f"{missing} corpus passages lack ColBERT rows"
    return plan, ord_of_rank


def chunks(msmarco, plan):
    """(shard, ranks [P], lens [P], rows [R, 128] f16) of corpus passages, in stream order, read sequentially."""
    for sh, lens, offs, idx, ranks in plan:
        with open(f"{msmarco}/{SEL}/emb_{sh:02d}.f16", "rb") as f:
            for a in range(0, len(lens), SHARD_PASSAGES):
                b = min(len(lens), a + SHARD_PASSAGES)
                lo, hi = np.searchsorted(idx, [a, b])
                if lo == hi:
                    continue
                f.seek(int(offs[a]) * DIM * 2)
                buf = np.fromfile(f, dtype="<f2", count=int(offs[b] - offs[a]) * DIM).reshape(-1, DIM)
                sel = idx[lo:hi]
                n = lens[sel]
                starts = offs[sel] - offs[a]
                rows = np.repeat(starts - np.cumsum(n) + n, n) + np.arange(n.sum())
                yield sh, ranks[lo:hi], n, buf[rows]


def prefetch(gen, depth=2):
    """`gen` run on a thread, `depth` items ahead (the read is the bottleneck)."""
    q = queue.Queue(depth)

    def run():
        try:
            for x in gen:
                q.put(x)
            q.put(None)
        except BaseException as e:  # noqa: BLE001 - re-raised on the consumer's side
            q.put(e)

    threading.Thread(target=run, daemon=True).start()
    while (x := q.get()) is not None:
        if isinstance(x, BaseException):
            raise x
        yield x


def maxsim(qflat, nq, rows, lens, tokens, dev):
    """[nq, P] float32 MaxSim of the queries (qflat [nq * 32, 128]) against P passages of `lens` rows,
    their rows back to back in `rows` [R, 128] (a device tensor). Length-bucketed so that each step's padded
    score tensor holds at most `tokens` document rows per query row; pad rows are masked out."""
    p = len(lens)
    out = torch.empty((nq, p), dtype=torch.float32, device=dev)
    flat = torch.cat([rows, rows.new_zeros((1, DIM))])  # row R: the pad
    starts = np.cumsum(lens) - lens
    order = np.argsort(lens, kind="stable")
    a = 0
    while a < p:
        b = a + 1
        while b < p and (b + 1 - a) * lens[order[b]] <= tokens:
            b += 1
        sel = order[a:b]
        width = int(lens[sel].max())
        ar = np.arange(width)
        idx = np.where(ar[None, :] < lens[sel, None], starts[sel, None] + ar[None, :], len(rows))
        idx = torch.from_numpy(idx).to(dev)
        d = flat[idx]  # [P', L, 128]
        s = (qflat @ d.reshape(-1, DIM).T).view(len(qflat), len(sel), width)
        s.masked_fill_((idx == len(rows))[None], -float("inf"))
        out[:, torch.from_numpy(sel).to(dev)] = s.amax(2).view(nq, QLEN, len(sel)).float().sum(1)
        a = b
    return out


def rescore(path, tag, qids, run, scores_of, w, pids):
    """Writes `run` ({qid: ranks}) with its first `w` re-ordered by MaxSim (scores_of(query, ranks))."""
    with open(path + ".tmp", "w") as f:
        for qi, qid in enumerate(qids):
            ranked = run.get(qid, np.empty(0, dtype=np.int64))
            sc = scores_of(qi, ranked[:w])
            head = [(float(sc[j]), ranked[j]) for j in np.argsort(-sc, kind="stable")]
            floor = head[-1][0] if head else 0.0
            rows = head + [(floor - (i + 1), k) for i, k in enumerate(ranked[w:])]
            f.write("".join(f"{qid} Q0 {pids[k]} {r + 1} {s:.6f} {tag}\n" for r, (s, k) in enumerate(rows)))
    os.replace(path + ".tmp", path)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("msmarco_dir")
    ap.add_argument("corpus_dir")
    ap.add_argument("mxbai_dir")
    ap.add_argument("out_dir")
    ap.add_argument("--device", default="cuda")
    ap.add_argument("--sizes", help="ascending, e.g. 250000,max (default: corpus.json's)")
    ap.add_argument("--tokens", type=int, default=8192)
    a = ap.parse_args()
    d, corpus, out, dev = a.msmarco_dir, a.corpus_dir, a.out_dir, a.device
    runs = f"{out}/runs"
    os.makedirs(runs, exist_ok=True)
    if dev == "cuda" and not torch.cuda.is_available():
        raise SystemExit("no CUDA GPU (use --device cpu for tests)")
    t0 = time.time()
    meta = json.load(open(f"{corpus}/corpus.json"))
    sizes = ([meta["max"] if s == "max" else int(float(s)) for s in a.sizes.split(",")] if a.sizes
             else sorted(int(n) for n in meta["sizes"]))
    assert sizes == sorted(set(sizes)) and 0 < sizes[0] and sizes[-1] <= meta["max"], sizes
    m = sizes[-1]
    pids = []
    with open(f"{corpus}/corpus.tsv") as f:
        for line in f:
            if len(pids) == m:
                break
            pids.append(line.split("\t", 1)[0])
    assert len(pids) == m, f"corpus.tsv holds {len(pids)} passages, sizes go to {m}"
    rank_of = {p: i for i, p in enumerate(pids)}
    sets = judged_queries(d, a.mxbai_dir)
    log(f"sizes {sizes}; queries {[(s[0], len(s[1])) for s in sets]}")

    enc = encode_queries(sets, out, dev)  # (a)
    mxbai_exact(sets, corpus, sizes, runs, pids, dev)  # (d)

    # (c)'s pairs: every (query, passage) in the first K of each thoth run found.
    found, keys = [], []
    at = 0
    for name, qids, _, _ in sets:
        qi = {q: at + i for i, q in enumerate(qids)}
        for arm in ARMS:
            for n in sizes:
                path = f"{runs}/{arm}.{n}.{name}.trec"
                if not os.path.exists(path):
                    continue
                run = read_run(path, rank_of)
                found.append((arm, n, name, run))
                for q, rk in run.items():
                    assert (rk < n).all(), f"{path}: {q} ranks a passage past the corpus of {n}"
                    keys.append(qi[q] * m + rk)
        at += len(qids)
    pair_key = np.unique(np.concatenate(keys)) if keys else np.empty(0, dtype=np.int64)
    pair_score = np.full(len(pair_key), np.nan, dtype=np.float32)
    log(f"thoth runs found: {len(found)}; {len(pair_key)} distinct (query, passage) pairs to rescore")

    plan, ord_of_rank = stream_plan(d, rank_of, m)
    pair_ord = ord_of_rank[pair_key % m]
    by_ord = np.argsort(pair_ord, kind="stable")
    pair_ord_sorted = pair_ord[by_ord]
    total = sum(int(p[1].sum()) for p in plan)
    log(f"stream: {len(plan)} shards, {sum(len(p[3]) for p in plan)} corpus passages of "
        f"{sum(len(p[1]) for p in plan)}; {total * DIM * 2 / 1e9:.0f} GB of rows to read")

    # (b) + (c): one sequential read of the token rows.
    dt = torch.float16 if dev == "cuda" else torch.float32
    nq = sum(len(s[1]) for s in sets)
    qflat = torch.from_numpy(np.concatenate([enc[s[0]] for s in sets]).reshape(-1, DIM)).to(dev, dt)
    top = TopK(nq, sizes, dev)
    o, done, t1, prev = 0, 0, time.time(), None

    def progress(sh):
        el = time.time() - t1
        log(f"shard {sh:02d} done: {o} of {m} passages scored, {done * DIM * 2 / 1e6 / el:.0f} MB/s of "
            f"corpus rows, {el:.0f} s")

    for sh, ranks, lens, rows in prefetch(chunks(d, plan)):
        if prev is not None and sh != prev:
            progress(prev)
        prev = sh
        scores = maxsim(qflat, nq, torch.from_numpy(rows).to(dev, dt), lens, a.tokens, dev)
        top.add(scores, torch.from_numpy(ranks).to(dev))
        lo, hi = np.searchsorted(pair_ord_sorted, [o, o + len(ranks)])
        if hi > lo:
            sel = by_ord[lo:hi]
            gq = torch.from_numpy(pair_key[sel] // m).to(dev)
            col = torch.from_numpy(pair_ord[sel] - o).to(dev)
            pair_score[sel] = scores[gq, col].cpu().numpy()
        o += len(ranks)
        done += int(lens.sum())
    if prev is not None:
        progress(prev)
    assert o == m, f"scored {o} passages of {m}"
    assert not np.isnan(pair_score).any(), "a rescore pair was never scored"
    write_sets(sets, top.runs(), "colbert", runs, pids)

    def scores_of(base):
        def f(qi, ranks):
            return pair_score[np.searchsorted(pair_key, (base + qi) * m + ranks)]
        return f

    offsets = {}
    at = 0
    for name, qids, _, _ in sets:
        offsets[name] = (at, qids)
        at += len(qids)
    for arm, n, name, run in found:
        base, qids = offsets[name]
        for w in WINDOWS:
            tag = f"{arm}+maxsim{w}"
            rescore(f"{runs}/{tag}.{n}.{name}.trec", tag, qids, run, scores_of(base), w, pids)
    log(f"DONE in {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
