#!/usr/bin/env python3
"""Self-test of the nre10-* scripts on a tiny synthetic MS MARCO v2 (thoth-ng-nre.10). Seconds on a CPU.

usage: nre10-selftest.py WORK_DIR [--relevance BIN --engine YAML] [--tokenizer tokenizer.json] [--corpus-only]

Builds in WORK_DIR (fresh) a fake MSMARCO_DIR (3 collection files, ColBERT shards of a selection, qrels,
queries) and a fake mxbai dir, then runs nre10-corpus.py, thoth's first stages (the relevance example's
binary BIN with engine config YAML; else random stand-in runs), nre10-colbert.py --device cpu (with stand-in
ColBERT query rows, so no model) and nre10-eval.py, and checks against naive numpy:
the corpus order (the key rule, nested rates, rows and texts by pid), the exhaustive MaxSim top 1000 per size,
the MaxSim rescores of every run, the exact mxbai top 1000. --tokenizer also checks the ColBERT query token ids
against colbert-ir/colbertv2.0's tokenizer.json. Needs numpy and torch (CPU); --tokenizer needs tokenizers.
"""
import argparse
import gzip
import hashlib
import importlib.util
import json
import os
import subprocess
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
FILES, PER_FILE, COLLECTION = 3, 2000, 6000
SEL_RATE, FRACTION = 0.5, 0.5
SIZES = [300, 800]  # and max
K = 1000
SETS = [("dev", "dev", "passv2_dev_queries.tsv", "passv2_dev_qrels.tsv", 1),
        ("dl21", "2021", "2021_queries.tsv", "2021.qrels.pass.final.txt", 2),
        ("dl22", "2022", "2022_queries.tsv", "2022.qrels.pass.withDupes.txt", 2)]


def unit(pid):
    return int.from_bytes(hashlib.blake2b(pid.encode(), digest_size=8).digest(), "little") / 2**64


def norm(x):
    return (x / np.linalg.norm(x, axis=-1, keepdims=True)).astype("<f2")


def build(work, rng):
    ms, mx = f"{work}/msmarco", f"{work}/mxbai"
    sel = f"{ms}/colbertv2_fp16_40m"
    for p in [f"{ms}/msmarco_v2_passage", f"{sel}/selection", mx]:
        os.makedirs(p)
    vocab = [f"w{i}" for i in range(400)]
    pids = [f"msmarco_passage_{f:02d}_{o * 397}" for f in range(FILES) for o in range(PER_FILE)]
    texts = {p: "  ".join(rng.choice(vocab, rng.integers(5, 30))) + "\t\n tail" for p in pids}
    # Queries and qrels: dev grade 1 only; DL graded 0-3, many judged.
    qrels, qtext, qvec = {}, {}, {}
    pool = rng.permutation(pids)
    at = 0
    for name, mxn, qf, rf, _ in SETS:
        nq = 30 if name == "dev" else 8
        lines, rows = [], []
        for i in range(nq + 3):  # 3 unjudged queries per set
            qid = f"{name}{i}"
            words = list(rng.choice(vocab, 3))
            qtext[qid] = " ".join(words)
            lines.append(f"{qid}\t{qtext[qid]}\r\n")
            qvec[qid] = rng.normal(size=1024)
            if i >= nq:
                continue
            judged = pool[at:at + (2 if name == "dev" else 20)]
            at += len(judged)
            for j, p in enumerate(judged):
                g = 1 if name == "dev" else int(rng.integers(0, 4))
                qrels[(name, qid, p)] = g
                if g >= 1:
                    texts[p] += " " + qtext[qid]
                rows.append(f"{qid}\t0\t{p}\t{g}\n" if name == "dev" else f"{qid} 0 {p} {g}\n")
        open(f"{ms}/{qf}", "w", newline="").write("".join(lines))
        open(f"{ms}/{rf}", "w").write("".join(rows))
        qids = [f"{name}{i}" for i in range(nq + 3)]
        open(f"{mx}/queries_{mxn}.tsv", "w").write("".join(f"{q}\t{qtext[q]}\n" for q in qids))
        norm(np.array([qvec[q] for q in qids])).tofile(f"{mx}/queries_{mxn}.f16")
    judged = {p for (_, _, p) in qrels}
    rel = {p for (_, _, p), g in qrels.items() if g >= 1}
    # Collection files, the ColBERT selection (all judged + a random half) and the mxbai subset.
    selected = {p for p in pids if p in judged or rng.random() < SEL_RATE}
    vec = {}
    for f in range(FILES):
        fp = [p for p in pids if p.startswith(f"msmarco_passage_{f:02d}_")]
        with gzip.open(f"{ms}/msmarco_v2_passage/msmarco_passage_{f:02d}.gz", "wt") as z:
            for p in fp:
                z.write(json.dumps({"pid": p, "passage": texts[p], "spans": "", "docid": "d"}) + "\n")
        sp = [p for p in fp if p in selected]
        lens = rng.integers(4, 21, len(sp)).astype(np.int32)
        np.save(f"{sel}/doclens_{f:02d}.npy", lens)
        norm(rng.normal(size=(int(lens.sum()), 128))).tofile(f"{sel}/emb_{f:02d}.f16")
        open(f"{sel}/selection/pids_{f:02d}.txt", "w").write("".join(p + "\n" for p in sp))
        json.dump({"n_passages": len(sp), "n_vectors": int(lens.sum())}, open(f"{sel}/shard_{f:02d}.json", "w"))
        mp = [p for p in sp if p in judged or unit(p) < FRACTION]
        for p in mp:
            q = next((qvec[q] for (_, q, pp), g in qrels.items() if pp == p and g >= 1), None)
            vec[p] = rng.normal(size=1024) + (0 if q is None else 3 * q / np.linalg.norm(q) * 32)
        norm(np.array([vec[p] for p in mp])).tofile(f"{mx}/emb_{f:02d}.f16")
        open(f"{mx}/pids_{f:02d}.txt", "w").write("".join(p + "\n" for p in mp))
        json.dump({"shard": f, "subset_fraction": FRACTION, "n_passages": len(mp)}, open(f"{mx}/shard_{f:02d}.json", "w"))
    # An encoding of every passage (msmarco-v2-mxbai.py --all), for the 40M corpus.
    mxa = f"{work}/mxbai-all"
    os.makedirs(mxa)
    for f in range(FILES):
        fp = [p for p in pids if p.startswith(f"msmarco_passage_{f:02d}_")]
        norm(np.array([vec.get(p, rng.normal(size=1024)) for p in fp])).tofile(f"{mxa}/emb_{f:02d}.f16")
        open(f"{mxa}/pids_{f:02d}.txt", "w").write("".join(p + "\n" for p in fp))
        json.dump({"shard": f, "passages": "all", "subset_fraction": 1.0, "n_passages": len(fp)},
                  open(f"{mxa}/shard_{f:02d}.json", "w"))
    return ms, mx, mxa, texts, judged, rel, selected


def run(*args):
    print("+", " ".join(args), flush=True)
    subprocess.run(args, check=True)


def load(name):
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), f"{HERE}/{name}.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def check_corpus(work, ms, mx, texts, judged, rel, selected):
    c = f"{work}/corpus"
    meta = json.load(open(f"{c}/corpus.json"))
    s = (len(selected) - len(judged)) / (COLLECTION - len(judged))
    assert abs(meta["s"] - s) < 1e-12, (meta["s"], s)
    lines = [line.rstrip("\n").split("\t") for line in open(f"{c}/corpus.tsv")]
    n = meta["max"]
    assert len(lines) == n == meta["n"]
    mxp = [line.strip() for f in range(FILES) for line in open(f"{mx}/pids_{f:02d}.txt")]
    key = {p: -1 if p in rel else unit(p) if p in judged else unit(p) * s for p in mxp}
    want = sorted(mxp, key=lambda p: (key[p], unit(p)))
    want = [p for p in want if key[p] < FRACTION * s]
    assert [p for p, _ in lines] == want, "corpus order"
    assert all(t == " ".join(texts[p].split()) for p, t in lines), "corpus texts"
    rows = {}
    for f in range(FILES):
        e = np.fromfile(f"{mx}/emb_{f:02d}.f16", dtype="<f2").reshape(-1, 1024)
        rows.update(zip([line.strip() for line in open(f"{mx}/pids_{f:02d}.txt")], e))
    emb = np.fromfile(f"{c}/corpus.f16", dtype="<f2").reshape(n, 1024)
    assert all((emb[i] == rows[p]).all() for i, (p, _) in enumerate(lines)), "corpus rows"
    # Nested sampling: the corpus of size N is rel + judged non-rel below r + non-judged below r / s.
    for N in SIZES + [n]:
        r = key[want[N - 1]]
        got = set(want[:N])
        assert got == {p for p in mxp if p in rel or (p in judged and unit(p) <= r)
                       or (p not in judged and unit(p) * s <= r)}, N
    assert len(rel) == meta["counts"]["relevant"]
    print(f"corpus ok: max {n}, s {s:.4f}, {meta['counts']}")
    return [p for p, _ in lines], emb, meta


def check_corpus_all(c, mxa, texts, rel):
    """The corpus over every passage, capped at the largest size: relevant first, then every other passage
    by unit (s = 1), so each size is the relevant ones plus a uniform sample of all the others."""
    meta = json.load(open(f"{c}/corpus.json"))
    n = SIZES[-1]
    assert meta["s"] == 1.0 and meta["every_passage"] and meta["max"] == COLLECTION and meta["n"] == n, meta
    lines = [line.rstrip("\n").split("\t") for line in open(f"{c}/corpus.tsv")]
    pids = [line.strip() for f in range(FILES) for line in open(f"{mxa}/pids_{f:02d}.txt")]
    key = {p: -1 if p in rel else unit(p) for p in pids}
    want = sorted(pids, key=lambda p: (key[p], unit(p)))[:n]
    assert [p for p, _ in lines] == want, "corpus order"
    assert all(t == " ".join(texts[p].split()) for p, t in lines), "corpus texts"
    rows = {}
    for f in range(FILES):
        e = np.fromfile(f"{mxa}/emb_{f:02d}.f16", dtype="<f2").reshape(-1, 1024)
        rows.update(zip([line.strip() for line in open(f"{mxa}/pids_{f:02d}.txt")], e))
    emb = np.fromfile(f"{c}/corpus.f16", dtype="<f2").reshape(n, 1024)
    assert all((emb[i] == rows[p]).all() for i, (p, _) in enumerate(lines)), "corpus rows"
    for N in SIZES:
        r = key[want[N - 1]]
        assert set(want[:N]) == {p for p in pids if p in rel or unit(p) <= r}, N
    assert meta["counts"]["relevant"] == len(rel) and not os.path.exists(f"{c}/tmp")
    print(f"corpus over every passage ok: {n} of max {meta['max']}, {meta['counts']}")


def fake_runs(work, pids, sizes, sets, rng):
    os.makedirs(f"{work}/out/runs", exist_ok=True)
    for name, qids in sets:
        for n in sizes:
            for arm in ["bm25", "vector", "hybrid"]:
                with open(f"{work}/out/runs/{arm}.{n}.{name}.trec", "w") as f:
                    for q in qids[:-1]:  # one query without hits
                        for r, k in enumerate(rng.permutation(n)[:min(K, n - 7)]):
                            f.write(f"{q} Q0 {pids[k]} {r + 1} {1 / (r + 1)} {arm}\n")


def read_run(path):
    got = {}
    for line in open(path):
        q, _, p, r, s, _ = line.split()
        got.setdefault(q, []).append((int(r), p, float(s)))
    return {q: [(p, s) for _, p, s in sorted(v)] for q, v in got.items()}


def check_offline(work, ms, mx, pids, emb, sizes, sets):
    out = f"{work}/out"
    rank_of = {p: i for i, p in enumerate(pids)}
    sel = f"{ms}/colbertv2_fp16_40m"
    toks = {}
    for f in range(FILES):
        sp = [line.strip() for line in open(f"{sel}/selection/pids_{f:02d}.txt")]
        lens = np.load(f"{sel}/doclens_{f:02d}.npy")
        e = np.fromfile(f"{sel}/emb_{f:02d}.f16", dtype="<f2").reshape(-1, 128).astype(np.float32)
        offs = np.concatenate([[0], np.cumsum(lens)])
        toks.update((p, e[offs[i]:offs[i + 1]]) for i, p in enumerate(sp))
    for name, mxn, qids in sets:
        q = np.fromfile(f"{out}/colbert_queries_{name}.f16", dtype="<f2").reshape(len(qids), 32, 128).astype(np.float32)
        ms_all = np.array([[(qq @ toks[p].T).max(1).sum() for p in pids] for qq in q])  # [nq, max]
        qv = np.fromfile(f"{mx}/queries_{mxn}.f16", dtype="<f2").reshape(-1, 1024)
        allq = [line.split("\t")[0] for line in open(f"{mx}/queries_{mxn}.tsv")]
        dots = qv[[allq.index(x) for x in qids]].astype(np.float32) @ emb.astype(np.float32).T
        for n in sizes:
            for tag, sc in [("colbert", ms_all), ("mxbai-exact", dots)]:
                got = read_run(f"{out}/runs/{tag}.{n}.{name}.trec")
                for i, qid in enumerate(qids):
                    want = np.argsort(-sc[i, :n], kind="stable")[:K]
                    g = got[qid]
                    assert len(g) == len(want), (tag, n, qid)
                    gs = np.array([s for _, s in g])
                    assert np.allclose(gs, sc[i, want], atol=2e-3), (tag, n, qid)
                    assert np.allclose(sc[i, [rank_of[p] for p, _ in g]], gs, atol=2e-3), (tag, n, qid)
            for arm in ["bm25", "vector", "hybrid"]:
                base = read_run(f"{out}/runs/{arm}.{n}.{name}.trec")
                for w in [100, 1000]:
                    got = read_run(f"{out}/runs/{arm}+maxsim{w}.{n}.{name}.trec")
                    assert set(got) == set(base), (arm, w, n, name)
                    for qid, b in base.items():
                        i = qids.index(qid)
                        head = [p for p, _ in b[:w]]
                        hs = np.array([ms_all[i, rank_of[p]] for p in head])
                        want = [head[j] for j in np.argsort(-hs, kind="stable")] + [p for p, _ in b[w:]]
                        g = [p for p, _ in got[qid]]
                        if g != want:  # only near-ties may swap
                            gs = np.array([ms_all[i, rank_of[p]] for p in g[:len(head)]])
                            assert g[len(head):] == want[len(head):] and set(g) == set(want), (arm, w, qid)
                            assert (np.diff(gs) <= 2e-3).all(), (arm, w, qid)
                        assert all(a[1] >= c[1] for a, c in zip(got[qid], got[qid][1:])), "scores never rise"
    print("offline arms ok: colbert, mxbai-exact, rescores match numpy")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("work_dir")
    ap.add_argument("--relevance")
    ap.add_argument("--engine")
    ap.add_argument("--tokenizer")
    ap.add_argument("--corpus-only", action="store_true", help="only nre10-corpus.py's checks (no torch)")
    a = ap.parse_args()
    work = os.path.abspath(a.work_dir)
    assert not os.path.exists(work), f"{work} exists"
    rng = np.random.default_rng(7)
    py = [sys.executable, "-I"]
    if not a.corpus_only:
        load("nre10-eval").self_check()
    if a.tokenizer:
        check_tokens(a.tokenizer)
    ms, mx, mxa, texts, judged, rel, selected = build(work, rng)
    run(*py, f"{HERE}/nre10-corpus.py", ms, mx, f"{work}/corpus", "--sizes", ",".join(map(str, SIZES)) + ",max",
        "--collection", str(COLLECTION))
    pids, emb, meta = check_corpus(work, ms, mx, texts, judged, rel, selected)
    run(*py, f"{HERE}/nre10-corpus.py", ms, mxa, f"{work}/corpus-all", "--sizes", ",".join(map(str, SIZES)),
        "--collection", str(COLLECTION))
    check_corpus_all(f"{work}/corpus-all", mxa, texts, rel)
    if a.corpus_only:
        print("SELFTEST OK (corpus only)")
        return
    sizes = SIZES + [meta["max"]]
    qrels = {name: {line.split()[0] for line in open(f"{ms}/{rf}")} for name, _, _, rf, _ in SETS}
    sets = [(name, mxn, [line.split("\t")[0] for line in open(f"{mx}/queries_{mxn}.tsv")
                         if line.split("\t")[0] in qrels[name]]) for name, mxn, _, _, _ in SETS]
    if a.relevance:
        run(a.relevance, a.engine, f"{work}/corpus", ms, mx, f"{work}/data", f"{work}/out",
            ",".join(map(str, SIZES)) + ",max")
    else:
        fake_runs(work, pids, sizes, [(n, q) for n, _, q in sets], rng)
    for name, _, qids in sets:  # stand-in ColBERT query rows: the encoder needs the model
        norm(rng.normal(size=(len(qids), 32, 128))).tofile(f"{work}/out/colbert_queries_{name}.f16")
        open(f"{work}/out/colbert_queries_{name}.qids", "w").write("".join(q + "\n" for q in qids))
    run(*py, f"{HERE}/nre10-colbert.py", ms, f"{work}/corpus", mx, f"{work}/out", "--device", "cpu",
        "--tokens", "64")
    check_offline(work, ms, mx, pids, emb, sizes, sets)
    run(*py, f"{HERE}/nre10-eval.py", f"{work}/out/runs", ms)
    rows = list(open(f"{work}/out/runs/eval.csv"))
    assert len(rows) == 1 + 3 * len(sizes) * 11, len(rows)
    print("SELFTEST OK")


def check_tokens(path):
    from tokenizers import Tokenizer
    tok = Tokenizer.from_file(path)
    c = load("nre10-colbert")
    texts = ["what is a lobster roll", "x " * 50, ""]
    ids, att = c.query_ids(tok, texts)
    assert ids.shape == att.shape == (3, 32)
    for i, t in enumerate(texts):
        e = tok.encode(". " + t).ids
        n = min(len(e), 32)
        assert ids[i, 0] == 101 and ids[i, 1] == 1, ids[i, :3]  # [CLS], [Q] in place of "."
        assert e[1] == tok.token_to_id(".")
        assert list(ids[i, 2:n - 1]) == e[2:n - 1]
        assert ids[i, n - 1] == 102  # [SEP], also when truncated
        assert (ids[i, n:] == 103).all() and (att[i, :n] == 1).all() and (att[i, n:] == 0).all()
    assert att[1].sum() == 32 and att[2].sum() == 3  # truncated; "" is [CLS] [Q] [SEP]
    print("ColBERT query tokens ok:", ids[0][:10].tolist(), att[0][:10].tolist())


if __name__ == "__main__":
    main()
