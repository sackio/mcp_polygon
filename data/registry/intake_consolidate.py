#!/usr/bin/env python3
"""intake_consolidate: desk book-input inventories (registry/intake/<desk>.tsv; Ben #tradedesk/#alpaca 11-15) -> what the PIT store
must do with each path. Classes:
  REFDATA      registered refdata parquet: snapshot_inplace covers it (or it is over the size cap -> listed)
  SNAPSHOT     a file outside refdata that is rewritten in place and is an input: added to asof_inputs.tsv (snapshotted from now on)
  NO-SNAPSHOT  never overwritten (one file per date / write-once / append with a per-row known_at): its own rule, nothing to copy
  BOOK-STATE   the book's own state/output: a replay uses its own copy, never the live file
  LIVE-API     a live vendor/API read (massive:, alpaca:, URL): replay must use alpaca's stored vintage via resolve_dataset_asof
  EXT-REGISTERED  registered in external.json but not readable from the loop pod: the owner holds history, its rule applies
  CONFIG       a credentials/config file (.env*): not data
  UNRESOLVED   relative/templated path that does not resolve, missing file, or no rule: needs the desk
  UNREACHABLE  under an NFS mount that did not answer a 3 s stat this run (host down): skipped, nothing touched
Writes asof_inputs.tsv (SNAPSHOT rows, preserving existing rows) and prints a per-class report."""
import csv, glob, os, re, sys, json
H = os.path.dirname(os.path.abspath(__file__)) + '/'; R = H.replace('registry/', 'refdata/')
meta = json.load(open(H + 'meta.json')); idx = {}
EXTPRE = [re.split(r'[<{*]', x.get('path') or '')[0] for x in json.load(open(H + 'external.json')) if (x.get('path') or '').startswith('/')]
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
ROOTS = ('/mnt/nas/data/code/tradedesk/projects/', '/mnt/nas/data/quantum/lab/gpusearch/')  # mounted read-only in the loop pod
STATE = re.compile(r'book.?state|book-owned|book-private|own state|in-run|per-run|state written|state JSON|position state|output|replay-owned|own log|start(s)? empty|replay must (start|regenerate)', re.I)
import glob as G
def _dead_mounts(limit=3.0):
    """NFS mountpoints that do not answer a stat within `limit` s (server7 down 12-20 04:15Z: os.path.exists on /mnt/s7bulk/...
    blocked every run past its 120 s timeout). A path under one is classed UNREACHABLE and never touched this run."""
    import threading
    try: mps = [l.split()[1] for l in open('/proc/mounts') if l.split()[2].startswith('nfs')]
    except OSError: return []
    ok = set()
    def probe(m):
        try: os.stat(m); ok.add(m)
        except OSError: ok.add(m)   # an error answered: the server is there
    ts = [threading.Thread(target=probe, args=(m,), daemon=True) for m in mps]
    for t in ts: t.start()
    for t in ts: t.join(max(0.0, limit))
    return sorted(m for m in mps if m not in ok)
DEAD = _dead_mounts()
if DEAD: print('intake: unreachable mounts skipped:', ' '.join(DEAD), file=sys.stderr)
def _dead(p): return any(p == m or p.startswith(m.rstrip('/') + '/') for m in DEAD)
def expand(p):
    # {a,b} braces and * globs -> concrete files; <D>/<YYYY>/D.parquet/date=D templates -> the directory (snapshot every file in it)
    p = p.split(' (')[0].strip()
    p = p.replace('/volume2/overflow/', '/mnt/overflow/')
    if ' + ' in p:
        d = os.path.dirname(p.split(' + ')[0]) + '/'
        return [q for x in p.split(' + ') for q in expand(x if x.startswith('/') else d + x)]
    m = re.search(r'\{([^}]*)\}', p)
    if m: return [q for x in m.group(1).split(',') for q in expand(p[:m.start()] + x.strip() + p[m.end():])]
    if _dead(p): return [p]   # never glob under an unreachable mount
    if '/' not in p: return [p]   # prose / bare names (a desk row like 'tickers*'): not a path
    if '*' in p:  # glob ONLY the last component (one directory listing); a wildcard in a directory part is a partition tree: never walk it
        d, f = p.rsplit('/', 1)
        return sorted(G.glob(p)) or [p] if '*' not in d and '=' not in d else [p]
    if re.search(r'<[^>]+>|/D\.|date=D|/D_', p): return [re.split(r'<[^>]+>|/D\.|date=D|/D_', p)[0].rsplit('/', 1)[0] + '/']
    return [p]
out = {}
stat = {}; EXTN = {v[1]: v[0] for v in EXT.values()}
rows = [(d, dict(r, path=q)) for d, r in rows for q in expand(r['path'])]
for desk, r in rows:
    p = r['path']; rule = r.get('known_at_rule') or r.get('proposed_known_at') or r.get('proposed_known_at_rule') or ''
    ow = (r.get('overwritten_in_place') or '').lower(); key = p
    if STATE.search(rule) or STATE.search(r.get('writer', '')) and 'book' in r.get('writer', '').lower() and ow.startswith('y') and 'artifact' not in p:
        c = 'BOOK-STATE'
    elif re.match(r'(massive|polygon|alpaca|mind):|https?://|/v\d+/', p):
        c = 'LIVE-API'
    elif p.startswith(R) or p.startswith('refdata/') or p.startswith('/refdata/') or p.startswith('dataset '):
        n = re.sub(r'\.parquet$', '', os.path.basename(p.replace('dataset ', '')))
        c = 'REFDATA' if n in meta or n.rstrip('/') + '/' in meta else 'UNRESOLVED'
        top = p[len(R):].split('/')[0] + '/' if p.startswith(R) and '/' in p[len(R):] else ''
        if c == 'UNRESOLVED' and top in meta: c, n = 'REFDATA', top   # a file inside a registered refdata dir collection (e.g. regime/)
        if c == 'REFDATA' and idx.get(n, 'yes') != 'yes': c = 'REFDATA-OVERCAP'
        key = n
    elif not p.startswith('/') or '<' in p or '{' in p or '|' in p or '*' in p:
        c = 'NO-SNAPSHOT' if not ow.startswith('y') else 'UNRESOLVED'
    elif os.path.basename(p.rstrip('/')).startswith('.env'):
        c = 'CONFIG'
    elif p.endswith('.pkl') and '/runs/' in p:
        c = 'BOOK-STATE'
    elif _dead(p):
        c = 'UNREACHABLE'
    elif not os.path.exists(p) and any(len(p.rstrip('/').split('/')) > 4 and (x.startswith(p.rstrip('/')) or p.startswith(x)) for x in EXTPRE):
        c = 'EXT-REGISTERED'
    elif not os.path.exists(p):
        c = 'UNRESOLVED'
    elif p.endswith('/'):
        # dated dirs: capture every file (sha dedup -> a write-once file is copied once, a rewritten one each time) when under a
        # mounted desk root and not a huge per-ticker tree; otherwise only if flagged rewritten
        try: nf = len(os.listdir(p))
        except OSError: nf = 10**9
        c = 'SNAPSHOT-DIR' if (p.startswith(ROOTS) and nf <= 2000) or (ow.startswith('y') and nf <= 2000) else 'NO-SNAPSHOT'
    elif ow.startswith('y') or p.startswith(ROOTS):
        c = 'SNAPSHOT'
    else:
        c = 'NO-SNAPSHOT'
    stat.setdefault(desk, []).append((r.get('book_label', ''), r['path'], c, key if c.startswith('REFDATA') else '', rule[:120].replace('\t', ' ')))
    o = out.setdefault((c, key), {'desks': set(), 'books': set(), 'rule': rule, 'writer': r.get('writer', ''), 'ow': ow})
    o['desks'].add(desk); o['books'].update(x.strip() for x in r.get('book_label', '').split(',') if x.strip())
new = []
for (c, p), o in sorted(out.items()):
    if c in ('SNAPSHOT', 'SNAPSHOT-DIR') and p not in EXT:
        q = p.rstrip('/'); n = re.sub(r'[^a-z0-9]+', '_', (q.split('/projects/')[-1] if '/projects/' in q else q.split('/gpusearch/')[-1] if '/gpusearch/' in q else os.path.basename(q)).lower()).strip('_')
        EXT[p] = [n, p, ','.join(sorted(o['desks'])), ','.join(sorted(o['books'])), o['rule'][:200].replace('\t', ' ')]; new.append(n)
with open(H + 'asof_inputs.tsv.part', 'w') as f:
    f.write('name\tpath\towner\tbooks\tknown_at_rule\n'); f.writelines('\t'.join(v) + '\n' for v in sorted(EXT.values()))
os.replace(H + 'asof_inputs.tsv.part', H + 'asof_inputs.tsv')
for (c, p), o in out.items():
    if c in ('SNAPSHOT', 'SNAPSHOT-DIR'): EXTN[p] = EXT[p][0]
os.makedirs(H + 'intake/_status', exist_ok=True)
MEAN = {'REFDATA': 'captured under collection name', 'REFDATA-OVERCAP': 'too big to copy: rely on the per-row available_at rule', 'SNAPSHOT': 'captured (asof_inputs.tsv)',
        'SNAPSHOT-DIR': 'every file in the dir captured, as collection/<file>', 'NO-SNAPSHOT': 'not rewritten: read with its own known_at rule',
        'BOOK-STATE': 'book state: replay uses its own copy',
        'CONFIG': 'credentials/config, not data: not captured',
        'EXT-REGISTERED': 'registered by reference (external.json); owner keeps history, read with its available_at rule',
        'LIVE-API': 'live API read: replay uses the stored vintage (alpaca, resolve_dataset_asof); none stored -> flag', 'UNRESOLVED': 'needs owner/decision (see massive summary)',
        'UNREACHABLE': 'its mount did not answer this run (host down): not checked, previous capture stands'}
# dataset_id per row (book input registration, Ben #quantum-navigator 11-18 09:52): the registry name a book should read.
# catalog name by path prefix (meta + external), else the asof_inputs name, else UNREGISTERED (queued in _status/_UNREGISTERED.tsv)
TPL = re.compile(r'[<{*]|YYYY|\bDAY\b|=\*')
CATP = sorted(((TPL.split(x['path'])[0].rstrip('/'), x['name']) for x in json.load(open(H + 'catalog.json'))['datasets']
               if (x.get('path') or '').startswith('/') and len(TPL.split(x['path'])[0].rstrip('/').split('/')) > 4), key=lambda t: -len(t[0]))
CATN = {x['name'].rstrip('/') for x in json.load(open(H + 'catalog.json'))['datasets']}
ALIAS = (('/mnt/store/zquantum/qf-data/pit-universe-daily/', '/mnt/server5/zquantum/qf-data/pit-universe-daily/'), ('/mnt/store/zquantum/', '/mnt/server4_store/zquantum/'), ('/volume2/overflow/', '/mnt/overflow/'), ('/mnt/s7bulk/tradedesk/overflow/', '/mnt/overflow/tradedesk/'))
def dsid(p, c, k):
    if c.startswith('REFDATA'): return k
    if p in EXT: return EXT[p][0]
    b = re.sub(r'^(dataset |refdata/)', '', p.split(' (')[0].strip()).rstrip('/')
    if b.removesuffix('.parquet') in CATN: return b.removesuffix('.parquet')
    if not p.startswith('/') or (not p.startswith('/mnt/') and (' ' in p or not os.path.exists(p))): return '-' if b in ('', '-') else 'API'   # a REST/MCP/NATS read named in prose: rest_endpoint/nats_subject column, not a file
    q = p.rstrip('/')
    for a, z in ALIAS: q = q.replace(a, z)
    for pre, n in CATP:
        if q == pre or q.startswith(pre + '/') or pre.startswith(q + '/') or (q.startswith(pre) and not pre.endswith('/') and pre.rsplit('/', 1)[-1]): return n
    return 'UNREGISTERED' if c not in ('BOOK-STATE', 'CONFIG', 'LIVE-API') else '-'
UNREG = {}
RAWRULE = {(dk, r.get('book_label', ''), r['path']): (r.get('known_at_rule') or '') for dk, r in rows}
for d, L in stat.items():
    with open(H + f'intake/_status/{d}.tsv', 'w') as f:
        f.write('book_label\tpath\tclass\tcollection\tmeaning\tknown_at_rule\tdataset_id\n')
        for b, p, c, k, ru in L:
            k = k or (EXT[p][0] if c.startswith('SNAPSHOT') and p in EXT else '')
            di = dsid(p, c, k)
            if di == 'UNREGISTERED' and c not in ('BOOK-STATE', 'UNREACHABLE'):
                pk = re.sub(r'(?<!\d)(\d{8}|\d{4}-\d{2}-\d{2})(?!\d)', '<D>', p)   # one queue row per dated family, not per file
                u = UNREG.setdefault(pk, {'desks': set(), 'books': set(), 'rule': ru, 'class': c}); u['desks'].add(d); u['books'].update(x.strip() for x in b.split(',') if x.strip())
            if c.startswith('REFDATA'):
                mv = meta.get(k) or meta.get(k + '/') or {}
                reg = (f"avail_col={mv['avail_col']}; " if mv.get('avail_col') else '') + str(mv.get('available_at') or mv.get('pit_note') or '')
                ru = ('REGISTRY RULE: ' + reg.replace('\t', ' ').replace('\n', ' ')[:300]) if reg.strip() else 'REGISTRY RULE MISSING (massive to add)'
                if mv.get('unsafe_fields'):  # FIELD-level: only a book whose desk says it reads them (intake estimate_unsafe_pre1114=window|unsafe)
                    raw = RAWRULE.get((d, b, p), '')
                    tag = re.search(r'estimate_unsafe_pre1114=(\w+)', raw)
                    uf = ','.join(mv['unsafe_fields']['fields']) + ' before ' + mv['unsafe_fields']['before']
                    if tag and tag.group(1) == 'drop': pass
                    elif tag: ru = 'REPLAY-UNSAFE FIELDS ' + uf + ' | ' + ru
                    else: ru = 'UNCONFIRMED: does this book read ' + uf + '? (add estimate_unsafe_pre1114=drop|window to the intake known_at_rule) | ' + ru
            f.write(f'{b}\t{p}\t{c}\t{k}\t{MEAN.get(c, "")}\t{ru}\t{di}\n')
with open(H + 'intake/_status/_UNREGISTERED.tsv', 'w') as f:
    f.write('n_books\tpath\tclass\tdesks\tbooks\tknown_at_rule\n')
    for p, u in sorted(UNREG.items(), key=lambda t: (-len(t[1]['books']), t[0])):
        f.write(f"{len(u['books'])}\t{p}\t{u['class']}\t{','.join(sorted(u['desks']))}\t{','.join(sorted(u['books']))}\t{u['rule']}\n")
from collections import Counter
print('intake rows', len(rows), 'paths', len(out), dict(Counter(c for c, _ in out)), 'new snapshot inputs', len(new))
for (c, p), o in sorted(out.items()):
    if c in ('UNRESOLVED', 'SNAPSHOT-DIR', 'REFDATA-OVERCAP') or '-v' in sys.argv:
        print(c, p, '|', ','.join(sorted(o['desks'])), '|', o['ow'][:20], '|', o['rule'][:90])

# per-book spec list for quantum-engine replays (11-18): refreshed with every consolidation
import subprocess as _sp; _sp.run([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "book_specs.py")], timeout=120)
