#!/usr/bin/env python3
"""B2 (engine-scaling.md; massive/p0dn): asof.resolve(id, t) over every registry id via the on-disk index.
  1 FIXTURE (tests/asof_fixture/, shared with qf-engine): resolve_index matches expected.tsv row for row.
  2 SHIFT (no look-ahead): for every fixture and live index row k, resolve at k serves known_at <= k, and at k - 1us
    never serves a row stamped after t. RED control: a resolver that serves the next row (capture stamped after t), and
    one that uses < instead of <= , must both FAIL this check; the test fails if either passes.
  3 PARITY: for every snapshotted id, the index answer equals the legacy snapshot resolver at 3 sim times.
  4 RECEIPTS: every indexed id resolved at 3 sim times -> receipts/b2_resolve_<date>.tsv: a path or a named reason, never
    the live file unfiltered (row_rule / append_live answers carry row_filter).
Usage: test_asof_b2.py [REGISTRY_DIR] [INDEX_DIR]   exit 0 = pass"""
import os, sys, csv, datetime as dt
REG = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REG)
import asof
IX = sys.argv[2] if len(sys.argv) > 2 else asof.IX
asof.IX = IX
FX = os.path.join(REG, 'tests', 'asof_fixture')
US = dt.timedelta(microseconds=1); bad = 0
def z(x): return x.strftime('%Y-%m-%dT%H:%M:%S.%fZ')
def p(s): return dt.datetime.fromisoformat(s.replace('Z', '+00:00'))
def say(ok, *a):
    global bad; bad += not ok; print('PASS' if ok else 'FAIL', *a)

# 1 fixture
for r in csv.DictReader(open(os.path.join(FX, 'expected.tsv')), delimiter='\t'):
    g = asof.resolve_index(r['id'], r['t'], root=FX)
    want = None if r['path'] == 'REFUSED' else r['path']
    ok = g['path'] == want and (not r['basis'] or g.get('basis') == r['basis']) and (g.get('row_filter') or '') == (r['row_filter'] or '')
    say(ok, 'fixture', r['id'], r['t'], 'want', r['path'], r['basis'], r['row_filter'], 'got', g.get('path'), g.get('basis'), g.get('row_filter'), g.get('reason', '')[:60])

# 2 shift: resolvers under test
def served_ok(res, rid, root, rows):
    """True iff no answer at any row boundary serves a row stamped after t, and each boundary serves its own row."""
    for k in rows:
        for t, exact in ((p(k), True), (p(k) - US, False)):
            g = res(rid, z(t), root)
            if g.get('known_at') and g['known_at'] > z(t): return False   # look-ahead
            if exact and g.get('basis') != 'retired' and g.get('known_at') != k and not (g.get('known_at') or '') > k: return False   # <= at the boundary
    return True
def broken_next(rid, at, root):   # RED: serves the capture AFTER the correct one (a capture stamped after t)
    t = z(asof._ts(at)); rows = [l.rstrip('\n').split('\t') for l in open(os.path.join(root, rid + '.tsv'))][1:]
    for i, r in enumerate(rows):
        if r[0] > t: return {'path': r[1], 'known_at': r[0], 'basis': r[3]}
    return {'path': rows[-1][1], 'known_at': rows[-1][0], 'basis': rows[-1][3]}
def broken_lt(rid, at, root):     # RED: '<' instead of '<=' on the boundary
    t = z(asof._ts(at)); rows = [l.rstrip('\n').split('\t') for l in open(os.path.join(root, rid + '.tsv'))][1:]; best = None
    for r in rows:
        if r[0] < t: best = r
    return {'path': None} if best is None else {'path': best[1], 'known_at': best[0], 'basis': best[3]}
good = lambda rid, at, root: asof.resolve_index(rid, at, root=root)
def ids_in(root, n=None):
    L = sorted(f[:-4] for f in os.listdir(root) if f.endswith('.tsv') and not f.startswith('_') and f != 'expected.tsv')
    return L if n is None else L[:n]
def keys(root, rid): return [l.split('\t', 1)[0] for l in open(os.path.join(root, rid + '.tsv'))][1:]
for root, tag in ((FX, 'fixture'), (IX, 'live')):
    ids = ids_in(root); ng = sum(served_ok(good, i, root, keys(root, i)) for i in ids)
    say(ng == len(ids), f'shift GREEN {tag}: {ng}/{len(ids)} ids serve no row stamped after t and serve the boundary row at t')
    if tag == 'fixture':
        multi = [i for i in ids if len(keys(root, i)) > 1]
        for name, fn in (('next-capture', broken_next), ('lt-not-le', broken_lt)):
            caught = sum(not served_ok(fn, i, root, keys(root, i)) for i in multi)
            say(caught == len(multi), f'shift RED {name}: broken resolver caught on {caught}/{len(multi)} multi-row fixture ids')

# 3 parity vs the legacy snapshot resolver (same captures, two code paths)
T3 = ['2025-06-02T13:30:00Z', '2026-11-16T14:30:00Z', z(dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=15))]
snap = [i for i in ids_in(IX) if os.path.exists(os.path.join(asof.S, i, '_captures.tsv'))]; mism = []
for i in snap:
    for t in T3:
        a, b = asof.resolve(i, t), asof.resolve_index(i, t, root=IX)
        if a.get('path') != b.get('path') or (a.get('path') and a.get('capture_at') and p(a['capture_at']) != p(b['known_at'])):
            if not (a.get('path') is None and b.get('basis') == 'append_live'): mism.append((i, t, a.get('path'), b.get('path')))
say(not mism, f'parity snapshot ids: {len(snap)} ids x 3 times, mismatches {len(mism)}', mism[:3])

# 4 receipts at 3 sim times
os.makedirs(os.path.join(REG, 'receipts_b2'), exist_ok=True)
rf = os.path.join(REG, 'receipts_b2', f'b2_resolve_{dt.date.today().isoformat()}.tsv'); n = {'path': 0, 'reason': 0, 'unfiltered_live': 0}
with open(rf, 'w') as f:
    f.write('id\tt\tpath\tknown_at\tbasis\trow_filter\treason\n')
    for r in csv.DictReader(open(os.path.join(IX, '_ids.tsv')), delimiter='\t'):
        for t in T3:
            g = asof.resolve(r['id'], t)
            if g.get('path'):
                n['path'] += 1
                if g.get('basis') in ('row_rule', 'append_live') and not g.get('row_filter'): n['unfiltered_live'] += 1
            else: n['reason'] += 1; assert g.get('reason'), (r['id'], t)
            f.write('\t'.join([r['id'], t] + [str(g.get(k) or '').replace('\t', ' ')[:200] for k in ('path', 'known_at', 'basis', 'row_filter', 'reason')]) + '\n')
say(n['unfiltered_live'] == 0, f'receipts {rf}: answers with path {n["path"]}, named reasons {n["reason"]}, live file without row filter {n["unfiltered_live"]}')
print('B2', 'PASS' if not bad else f'FAIL ({bad})'); sys.exit(1 if bad else 0)
