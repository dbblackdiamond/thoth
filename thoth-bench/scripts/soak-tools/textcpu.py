"""python3 -I textcpu.py RESULT_DIR...: text-clause CPU per clause by component from a run's
perf-gate.txt.gz (cycles, leaf-first stacks), normalised by the text clauses soak.csv counts over the
gate-profile.log window (thoth-ng-o1qu.5). Components: tiers() skip tables (tail pread, CRC,
decode_tiers, their Vecs), Cursor::new bounds, block loads/decodes, the maxscore loop, pass 1. Each
also split by what the leaf is: user code, page faults on fresh anon pages, pread copies, mmap/munmap.
Frames are matched on their mangled (v0) names."""
import collections, csv, gzip, re, sys

HDR = re.compile(r'^(\S.*?)\s+(\d+)\s+[\d.]+:\s+(\d+)\s+\S+:')
FRAME = re.compile(r'^\s+[0-9a-f]+\s+(.*?)\s+\((.*)\)$')


def stacks(path):
    """(comm, frames root first, cycles) of each sample."""
    comm, period, st = None, 0, []
    with gzip.open(path, 'rt', errors='replace') as f:
        for line in f:
            m = HDR.match(line)
            if m:
                if comm:
                    yield comm, st[::-1], period
                comm, period, st = re.sub(r'[-\d]+$', '', m.group(1)), int(m.group(3)), []
            elif (m := FRAME.match(line)):
                st.append(re.sub(r'\+0x[0-9a-f]+$', '', m.group(1)))
    if comm:
        yield comm, st[::-1], period


def window(run):
    """Text clauses and mean MHz over the ticks of the gate profile."""
    g = [l for l in open(f'{run}/gate-profile.log') if l[0].isdigit()]
    a, b = int(g[0].split(',')[0]), int(g[-1].split(',')[0])
    rows = [r for r in csv.DictReader(open(f'{run}/soak.csv')) if a < int(r['tick']) <= b]
    clauses = sum(float(r['text_clauses_per_s']) for r in rows)
    mhz = sum(float(r['cpu_mhz_mean']) for r in rows) / len(rows)
    soak = sum(float(r['text_clause_cpu_ms']) * float(r['text_clauses_per_s']) for r in rows) / clauses
    return clauses, mhz, soak


def component(s):
    has = lambda k: any(k in f for f in s)
    if has('exec5tiers'):
        return 'tiers(): decode_tiers' if has('decode_tiers') else \
            'tiers(): tail read' if has('IndexFile4read') else 'tiers(): other (tail Vec, Reader)'
    if has('Cursor3new'):
        return 'Cursor::new (bound per skip entry)'
    if has('Cursor4load'):
        return 'Cursor::load decode' if has('decode_postings_block_into') else \
            'Cursor::load read_into' if has('read_at') else 'Cursor::load other'
    if has('exec8maxscore'):
        return 'maxscore advance' if has('Cursor7advance') else 'maxscore loop (block_max inlined)'
    if has('text') and has('Fan'):
        return 'pass-2 share setup/teardown'
    return 'pass 1 and other'


def kind(s):
    has = lambda k: any(k in f for f in s)
    if has('pread64') or has('filemap_read'):
        return 'pread copy'
    if has('exc_page_fault') or has('clear_page'):
        return 'page fault'
    if has('munmap') or has('mmap') or has('madvise'):
        return 'mmap/munmap'
    return 'kernel other' if 'kallsyms' in s[-1] else 'user/libc'


for run in sys.argv[1:]:
    clauses, mhz, soak = window(run)
    text = re.compile(r'Searcher4text')
    cat, total = collections.Counter(), 0
    for comm, s, v in stacks(f'{run}/perf-gate.txt.gz'):
        total += v
        if any(text.search(f) for f in s):
            cat[(component(s), kind(s))] += v
    ms = lambda c: c / (mhz * 1e3) / clauses
    comp = collections.Counter()
    for (c, _), v in cat.items():
        comp[c] += v
    print(f'{run}\n  {clauses:.0f} text clauses; perf {ms(sum(comp.values())):.1f} ms/clause, soak {soak:.1f}')
    for c, v in comp.most_common():
        split = ', '.join(f'{k} {ms(w):.1f}' for (c2, k), w in cat.most_common() if c2 == c and ms(w) >= 0.1)
        print(f'  {ms(v):6.1f} ms {100 * v / sum(comp.values()):4.1f}%  {c}  [{split}]')
