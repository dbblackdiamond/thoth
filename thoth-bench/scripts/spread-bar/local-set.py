"""thoth-ng-yyyx.74: a set for spread-bar on a laptop, real vectors with synthetic text, since
search-load's text searches need corpus.jsonl and queries.jsonl and the Cohere set
(fetch-cohere-wiki.py) holds none unless its text is fetched too.

Writes OUT: base.fbin, queries.fbin and the ground-truth files linked from VECTORS (any set with
them, e.g. fetch-cohere-wiki.py's), and
- corpus.jsonl: DOCS lines, line i {"title": "", "text": ...}, ~60 words as an MS MARCO passage;
- queries.jsonl: one line per row of queries.fbin, {"title": ..., "text": ""}, ~6 words.
Words are drawn, seed 0, from a vocabulary of 50,000 made-up words by a Zipf law of exponent 1,
as natural text's are, so a query mixes words of long and short posting lists. Not MS MARCO: a
text query's words are unrelated to its vector, so hybrid fuses two unrelated lists, which costs
the same work.

Usage: python3 -I local-set.py VECTORS OUT DOCS"""
import json
import os
import random
import struct
import sys
from itertools import accumulate

VOCAB, DOC_WORDS, QUERY_WORDS = 50_000, 60, 6


def word(rank):
    """A made-up word for `rank`: letters only, never an English stop word."""
    s = ""
    rank += 26 * 27  # three letters at least
    while rank:
        rank, r = divmod(rank, 26)
        s += chr(ord("a") + r)
    return "q" + s


def main():
    vectors, out, docs = sys.argv[1], sys.argv[2], int(sys.argv[3])
    os.makedirs(out, exist_ok=True)
    for f in os.listdir(vectors):
        if f.endswith((".fbin", ".ibin")) and not os.path.exists(os.path.join(out, f)):
            os.symlink(os.path.join(os.path.abspath(vectors), f), os.path.join(out, f))
    with open(os.path.join(out, "queries.fbin"), "rb") as f:
        queries = struct.unpack("<I", f.read(4))[0]
    words = [word(r) for r in range(VOCAB)]
    cum = list(accumulate(1 / (r + 1) for r in range(VOCAB)))
    rng = random.Random(0)
    draw = lambda n: " ".join(rng.choices(words, cum_weights=cum, k=n))
    for name, n, line in [
        ("corpus.jsonl", docs, lambda: {"title": "", "text": draw(DOC_WORDS)}),
        ("queries.jsonl", queries, lambda: {"title": draw(QUERY_WORDS), "text": ""}),
    ]:
        with open(os.path.join(out, name), "w") as f:
            for _ in range(n):
                f.write(json.dumps(line()) + "\n")


if __name__ == "__main__":
    main()
