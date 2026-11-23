"""python3 -I packs.py SOAK_LOG...: the per-Pack build phases (thoth-ng-37ei, thoth-ng-uhgc), from
the `pack build` lines a run logs with THOTH_LOG=info,thoth::build_step=debug: p50/p90/mean/sum
per field, post_ms = total - feed (what follows the feed: finishes, join, tail), and the share
of the feed the reading thread was blocked on a build thread's full queue (text the critical
side) vs. the share the build threads waited for batches (the reading thread the critical side).
Fields a run does not log count 0 (thread_finish_ms before 37ei)."""
import re
import sys

ANSI = re.compile(r'\x1b\[[0-9;]*m')
FIELDS = ['docs', 'threaded', 'feed_ms', 'blocked_ms', 'starved_ms', 'finish_ms',
          'thread_finish_ms', 'join_ms', 'tail_ms', 'total_ms']


def q(xs, f):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(f * len(xs)))] if xs else 0


for path in sys.argv[1:]:
    rows = []
    for line in open(path, errors='replace'):
        line = ANSI.sub('', line)
        if 'pack build' not in line:
            continue
        rows.append({k: int(v) for k, v in re.findall(r'(\w+)=(\d+)', line)})
    if not rows:
        print(path, 'no pack lines')
        continue
    print(f'{path}: {len(rows)} Pack builds')
    for k in FIELDS + ['post_ms', 'ms_per_kdoc']:
        if k == 'post_ms':
            xs = [r['total_ms'] - r['feed_ms'] for r in rows]
        elif k == 'ms_per_kdoc':
            xs = [1000 * r['total_ms'] / max(1, r['docs']) for r in rows]
        else:
            xs = [r.get(k, 0) for r in rows]
        print(f'  {k:17} p50 {q(xs, .5):8.0f}  p90 {q(xs, .9):8.0f}  mean {sum(xs) / len(xs):8.0f}  sum {sum(xs):9.0f}')
    th = [r for r in rows if r.get('threaded')]
    print(f'  threaded builds in {len(th)} of {len(rows)} Packs')
    # Share of the feed the reader spent blocked on the text thread's queue (text the critical side)
    fb = sum(r['blocked_ms'] for r in rows) / max(1, sum(r['feed_ms'] for r in rows))
    st = sum(r['starved_ms'] for r in th) / max(1, sum(r['feed_ms'] for r in th))
    print(f'  blocked/feed {fb:.2f}  starved/feed {st:.2f}')
