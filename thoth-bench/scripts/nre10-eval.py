#!/usr/bin/env python3
"""Quality table of thoth-ng-nre.10's TREC runs: MRR@10, nDCG@10, R@100, R@1000 per arm x N x set.

usage: nre10-eval.py RUNS_DIR MSMARCO_DIR [--csv PATH]     (default PATH: RUNS_DIR/eval.csv)
       nre10-eval.py --self-check

Runs are RUNS_DIR/<arm>.<N>.<set>.trec (relevance.rs, nre10-colbert.py), set in dev, dl21, dl22; ranked by their
rank column. Metrics are text_queries.rs / thoth_bench::quality's: MRR@10 and recall count grade >= 1 for dev
and >= 2 for DL21/22; nDCG@10 is trec_eval's (linear gains, the ideal from every judged grade). Means are over
every judged query of the set (a query the run lacks scores 0). Prints a markdown table, writes the CSV.
"""
import argparse
import csv
import glob
import math
import os
import sys

SETS = {"dev": ("passv2_dev_queries.tsv", "passv2_dev_qrels.tsv", 1),
        "dl21": ("2021_queries.tsv", "2021.qrels.pass.final.txt", 2),
        "dl22": ("2022_queries.tsv", "2022.qrels.pass.withDupes.txt", 2)}
ARMS = ["bm25", "vector", "hybrid"]
ORDER = [a + w for a in ARMS for w in ["", "+maxsim100", "+maxsim1000"]] + ["mxbai-exact", "colbert"]


def quality(ranked, judged, min_rel):
    """thoth_bench::quality::quality: [MRR@10, nDCG@10, R@100, R@1000]."""
    grade = lambda p: judged.get(p, 0)  # noqa: E731
    rr = next((1 / (r + 1) for r, p in enumerate(ranked[:10]) if grade(p) >= min_rel), 0.0)
    dcg = lambda gains: sum(g / math.log2(r + 2) for r, g in enumerate(gains[:10]))  # noqa: E731
    ndcg = dcg([grade(p) for p in ranked]) / dcg(sorted(judged.values(), reverse=True))
    relevant = max(1, sum(g >= min_rel for g in judged.values()))
    recall = lambda k: sum(grade(p) >= min_rel for p in ranked[:k]) / relevant  # noqa: E731
    return [rr, ndcg, recall(100), recall(1000)]


def self_check():
    """text_queries.rs' / quality.rs' unit-test numbers."""
    judged = {"a": 3, "b": 1, "c": 2}
    rr, ndcg, r100, r1000 = quality(["x", "c", "b"], judged, 2)
    assert rr == 0.5 and (r100, r1000) == (0.5, 0.5), (rr, r100, r1000)
    want = (2 / math.log2(3) + 1 / 2) / (3 + 2 / math.log2(3) + 1 / 2)
    assert abs(ndcg - want) < 1e-12, (ndcg, want)
    print("self-check ok")


def qrels(path):
    q = {}
    with open(path) as f:
        for line in f:
            p = line.split()
            if len(p) >= 4:
                q.setdefault(p[0], {})[p[2]] = int(p[3])
    return q


def read_run(path):
    got = {}
    with open(path) as f:
        for line in f:
            p = line.split()
            if len(p) >= 6:
                got.setdefault(p[0], []).append((int(p[3]), p[2]))
    return {q: [p for _, p in sorted(v)] for q, v in got.items()}


def main():
    if sys.argv[1:] == ["--self-check"]:
        return self_check()
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("runs_dir")
    ap.add_argument("msmarco_dir")
    ap.add_argument("--csv")
    a = ap.parse_args()
    judged = {}
    for name, (queries, qrels_file, min_rel) in SETS.items():
        qr = qrels(f"{a.msmarco_dir}/{qrels_file}")
        with open(f"{a.msmarco_dir}/{queries}", newline="") as f:
            qids = [line.split("\t", 1)[0].strip() for line in f if line.strip()]
        judged[name] = ([q for q in qids if q in qr], qr, min_rel)
    rows = []
    for path in glob.glob(f"{a.runs_dir}/*.trec"):
        arm, n, name = os.path.basename(path)[:-len(".trec")].rsplit(".", 2)
        if name not in judged:
            continue
        qids, qr, min_rel = judged[name]
        run = read_run(path)
        per = [quality(run.get(q, []), qr[q], min_rel) for q in qids]
        means = [sum(p[i] for p in per) / max(1, len(per)) for i in range(4)]
        rows.append([arm, int(n), name, len(qids)] + means)
    rank = {a: i for i, a in enumerate(ORDER)}
    rows.sort(key=lambda r: (list(SETS).index(r[2]), r[1], rank.get(r[0], len(ORDER)), r[0]))
    head = ["arm", "N", "set", "queries", "MRR@10", "nDCG@10", "R@100", "R@1000"]
    print("| " + " | ".join(head) + " |")
    print("|" + "---|" * len(head))
    for r in rows:
        print("| " + " | ".join(str(x) for x in r[:4]) + " | " + " | ".join(f"{x:.4f}" for x in r[4:]) + " |")
    out = a.csv or f"{a.runs_dir}/eval.csv"
    with open(out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(head)
        w.writerows(r[:4] + [f"{x:.6f}" for x in r[4:]] for r in rows)
    print(f"\n{len(rows)} rows; CSV: {out}")


if __name__ == "__main__":
    main()
