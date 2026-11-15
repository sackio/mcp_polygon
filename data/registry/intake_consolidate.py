#!/usr/bin/env python3
"""intake_consolidate: desk book-input inventories (registry/intake/<desk>.tsv; Ben #tradedesk/#alpaca 11-15) -> what the PIT store
must do with each path. Classes:
  REFDATA      registered refdata parquet: snapshot_inplace covers it (or it is over the size cap -> listed)
  SNAPSHOT     a file outside refdata that is rewritten in place and is an input: added to asof_inputs.tsv (snapshotted from now on)
  NO-SNAPSHOT  never overwritten (one file per date / write-once / append with a per-row known_at): its own rule, nothing to copy
  BOOK-STATE   the book's own state/output: a replay uses its own copy, never the live file
  UNRESOLVED   relative/templated path that does not resolve, missing file, or no rule: needs the desk
Writes asof_inputs.tsv (SNAPSHOT rows, preserving existing rows) and prints a per-class report."""
import csv, glob, os, re, sys, json
H = os.path.dirname(os.path.abspath(__file__)) + '/'; R = H.replace('registry/', 'refdata/')
meta = json.load(open(H + 'meta.json')); idx = {}
for l in open(R + '_snapshots/_index.tsv'):
    f = l.rstrip('\n').split('\t')
    if f[0] != 'collection': idx[f[0]] = f[2]
EXT = {}
for l in open(H + 'asof_inputs.tsv'):
    f = l.rstrip('\n').split('\t')
    if f[0] != 'name': EXT[f[1]] = f
rows = []
for fn in sorted(glob.glob(H + 'intake/*.tsv')):
    if fn.endswith('_TEMPLATE.tsv'): continue
    desk = os.path.basename(fn)[:-4]
    for r in csv.DictReader(open(fn), delimiter='\t'):
        r = {k.strip(): (v or '').strip() for k, v in r.items() if k}
        if r.get('path'): rows.append((desk, r))
STATE = re.compile(r'book.?state|book-owned|book-private|own state|in-run|per-run|state written|state JSON|position state|output|replay-owned|own log|start(s)? empty|replay must (start|regenerate)', re.I)
import glob as G
def expand(p):
    # {a,b} braces and * globs -> concrete files; <D>/<YYYY>/D.parquet/date=D templates -> the directory (snapshot every file in it)
    p = p.split(' (')[0].strip()
    m = re.search(r'\{([^}]*)\}', p)
    if m: return [q for x in m.group(1).split(',') for q in expand(p[:m.start()] + x.strip() + p[m.end():])]
    if '*' in p:  # glob ONLY the last component (one directory listing); a wildcard in a directory part is a partition tree: never walk it
        d, f = p.rsplit('/', 1)
        return sorted(G.glob(p)) or [p] if '*' not in d and '=' not in d else [p]
    if re.search(r'<[^>]+>|/D\.|date=D|/D_', p): return [re.split(r'<[^>]+>|/D\.|date=D|/D_', p)[0].rsplit('/', 1)[0] + '/']
    return [p]
out = {}
rows = [(d, dict(r, path=q)) for d, r in rows for q in expand(r['path'])]
for desk, r in rows:
    p = r['path']; rule = r.get('known_at_rule') or r.get('proposed_known_at') or r.get('proposed_known_at_rule') or ''
    ow = (r.get('overwritten_in_place') or '').lower(); key = p
    if STATE.search(rule) or STATE.search(r.get('writer', '')) and 'book' in r.get('writer', '').lower() and ow.startswith('y') and 'artifact' not in p:
        c = 'BOOK-STATE'
    elif p.startswith(R) or p.startswith('refdata/') or p.startswith('/refdata/') or p.startswith('dataset '):
        n = re.sub(r'\.parquet$', '', os.path.basename(p.replace('dataset ', '')))
        c = 'REFDATA' if n in meta or n.rstrip('/') + '/' in meta else 'UNRESOLVED'
        if c == 'REFDATA' and idx.get(n, 'yes') != 'yes': c = 'REFDATA-OVERCAP'
        key = n
    elif not p.startswith('/') or '<' in p or '{' in p or '|' in p or '*' in p:
        c = 'NO-SNAPSHOT' if not ow.startswith('y') else 'UNRESOLVED'
    elif not os.path.exists(p):
        c = 'UNRESOLVED'
    elif p.endswith('/'):
        c = 'SNAPSHOT-DIR' if ow.startswith('y') else 'NO-SNAPSHOT'
    elif ow.startswith('y'):
        c = 'SNAPSHOT'
    else:
        c = 'NO-SNAPSHOT'
    o = out.setdefault((c, key), {'desks': set(), 'books': set(), 'rule': rule, 'writer': r.get('writer', ''), 'ow': ow})
    o['desks'].add(desk); o['books'].update(x.strip() for x in r.get('book_label', '').split(',') if x.strip())
new = []
for (c, p), o in sorted(out.items()):
    if c in ('SNAPSHOT', 'SNAPSHOT-DIR') and p not in EXT:
        n = re.sub(r'[^a-z0-9]+', '_', ('__'.join(p.split('/projects/')[-1].split('/')) if '/projects/' in p else os.path.basename(p)).lower()).strip('_')
        EXT[p] = [n, p, ','.join(sorted(o['desks'])), ','.join(sorted(o['books'])), o['rule'][:200].replace('\t', ' ')]; new.append(n)
with open(H + 'asof_inputs.tsv.part', 'w') as f:
    f.write('name\tpath\towner\tbooks\tknown_at_rule\n'); f.writelines('\t'.join(v) + '\n' for v in sorted(EXT.values()))
os.replace(H + 'asof_inputs.tsv.part', H + 'asof_inputs.tsv')
from collections import Counter
print('intake rows', len(rows), 'paths', len(out), dict(Counter(c for c, _ in out)), 'new snapshot inputs', len(new))
for (c, p), o in sorted(out.items()):
    if c in ('UNRESOLVED', 'SNAPSHOT-DIR', 'REFDATA-OVERCAP') or '-v' in sys.argv:
        print(c, p, '|', ','.join(sorted(o['desks'])), '|', o['ow'][:20], '|', o['rule'][:90])
