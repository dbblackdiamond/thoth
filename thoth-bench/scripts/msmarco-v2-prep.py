#!/usr/bin/env python3
"""Corpus inputs of the text_queries example (thoth-ng-f4u) from MS MARCO v2 passage.

usage: msmarco-v2-prep.py <msmarco-v2-dir> <out-dir> [prefix_docs]

Reads <msmarco-v2-dir>/msmarco_v2_passage/msmarco_passage_NN.gz (gzip JSONL: pid, passage, ...)
once, in parallel per file, and writes to <out-dir>:
  judged.tsv  every passage judged in the dev, TREC DL 2021 and 2022 qrels, as pid<TAB>passage
  prefix.tsv  the first prefix_docs (default 10M) other passages in file order, the same way
Whitespace runs in a passage (tabs and newlines included) become one space.
"""
import json
import os
import subprocess
import sys
from multiprocessing import Pool

QRELS = ["passv2_dev_qrels.tsv", "2021.qrels.pass.final.txt", "2022.qrels.pass.withDupes.txt"]
# Files whose passages may fill the prefix: ~2M passages each.
PREFIX_FILES = 8
HEAD = b'{"pid": "'

judged = set()


def scan(job):
    path, out, prefix_cap = job
    pj = open(out + ".judged", "w")
    pp = open(out + ".prefix", "w")
    kept = 0
    z = subprocess.Popen(["pigz", "-dc", path], stdout=subprocess.PIPE, bufsize=1 << 20)
    for line in z.stdout:
        assert line.startswith(HEAD), line[:40]
        pid = line[len(HEAD):line.index(b'"', len(HEAD))].decode()
        is_judged = pid in judged
        if not is_judged and kept >= prefix_cap:
            continue
        text = " ".join(json.loads(line)["passage"].split())
        if is_judged:
            pj.write(f"{pid}\t{text}\n")
        else:
            pp.write(f"{pid}\t{text}\n")
            kept += 1
    assert z.wait() == 0, path
    pj.close()
    pp.close()
    return path


def main():
    src, out = sys.argv[1], sys.argv[2]
    prefix_docs = int(sys.argv[3]) if len(sys.argv) > 3 else 10_000_000
    for name in QRELS:
        for line in open(os.path.join(src, name)):
            parts = line.split()
            if len(parts) >= 4:
                judged.add(parts[2])
    print(f"{len(judged)} judged pids", flush=True)
    os.makedirs(os.path.join(out, "parts"), exist_ok=True)
    files = sorted(os.listdir(os.path.join(src, "msmarco_v2_passage")))
    jobs = [
        (os.path.join(src, "msmarco_v2_passage", f), os.path.join(out, "parts", f),
         prefix_docs if i < PREFIX_FILES else 0)
        for i, f in enumerate(files)
    ]
    with Pool(os.cpu_count()) as pool:
        for done in pool.imap_unordered(scan, jobs):
            print(f"scanned {done}", flush=True)
    found = 0
    with open(os.path.join(out, "judged.tsv"), "w") as j:
        for _, part, _ in jobs:
            for line in open(part + ".judged"):
                j.write(line)
                found += 1
    kept = 0
    with open(os.path.join(out, "prefix.tsv"), "w") as p:
        for _, part, _ in jobs:
            for line in open(part + ".prefix"):
                if kept == prefix_docs:
                    break
                p.write(line)
                kept += 1
    assert kept == prefix_docs, f"only {kept} prefix passages in {PREFIX_FILES} files"
    print(f"judged {found} of {len(judged)} pids, prefix {kept}; DONE", flush=True)


if __name__ == "__main__":
    main()
