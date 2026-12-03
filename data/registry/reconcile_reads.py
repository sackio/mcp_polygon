#!/usr/bin/env python3
"""reconcile_reads: alpaca's replay tracker (unregistered_reads.tsv, col host_path) vs the registry -> what massive must still do.
A read is COVERED when its host path is registered refdata (meta.json), registered by reference (external.json), a captured input
(asof_inputs.tsv) or a classified intake row (intake/_status/*.tsv, any class but UNRESOLVED). Credentials / service-account tokens
are not data. Everything else is printed as ACTION (book, host_path, label). PIT store DONE needs 0 ACTION rows for live books.
Usage: reconcile_reads.py [-v]"""
import csv, glob, json, os, re, sys
from collections import Counter
H = os.path.dirname(os.path.abspath(__file__)) + '/'; R = H.replace('registry/', 'refdata/')
U = '/mnt/overflow/alpaca/historical-gate/runs/oneclock/_ref/unregistered_reads.tsv'
meta = json.load(open(H + 'meta.json')); ext = json.load(open(H + 'external.json'))
pre = lambda p: re.split(r'[<{*]', p)[0]
EXTP = [pre(x['path']) for x in ext if (x.get('path') or '').startswith('/') and len(pre(x['path'])) > 12]
AIN = {l.split('\t')[1].rstrip('/') for l in open(H + 'asof_inputs.tsv').read().splitlines()[1:] if l.count('\t') >= 1}
ST = {}
for f in glob.glob(H + 'intake/_status/*.tsv'):
    for r in csv.DictReader(open(f), delimiter='\t'):
        if r.get('class') not in (None, 'UNRESOLVED'): ST[r['path'].rstrip('/')] = r['class']
CRED = re.compile(r'API_KEY|SECRET|\.secrets|/holder$|\.env|serviceaccount/token')
D = re.compile(r'\d{4}-\d\d-\d\d|\d{8}')

HARNESS = ('/mnt/nas/data/code/forks/alpaca-mcp-server/tools/replay/',)

ALIAS = (('/mnt/s7hot/hot-cache/quantum/', '/mnt/nas/data/quantum/'),)   # server7 hot-cache mirrors the NAS tree (same files+mtimes, checked 11-15)

def hostpath(h):
    # alpaca PVC form pvc:<ns>/<claim>=nfs:<ip>:<backing>:<path in claim> -> <backing><path in claim>
    m = re.match(r'pvc:[^=]+=(?:nfs:[^:]+:)?([^:]+):(.*)$', h)
    if m: h = m.group(1).rstrip('/') + '/' + m.group(2).lstrip('/')
    for a, b in ALIAS:
        if h.startswith(a): h = b + h[len(a):]
    return h

def cover(p):
    p = os.path.normpath(hostpath(p).rstrip('/'))
    if p.startswith(HARNESS): return 'harness'
    if p.startswith(R):
        n = os.path.basename(p).replace('.parquet', '')
        if p.startswith(R + '_snapshots'): return 'pit-store'
        if n in meta or n + '/' in meta or os.path.basename(os.path.dirname(p)) + '/' in meta: return 'meta'
    if p in ST: return 'intake:' + ST[p]
    d = os.path.dirname(p)
    if d in ST and ST[d] in ('SNAPSHOT-DIR', 'NO-SNAPSHOT', 'BOOK-STATE', 'EXT-REGISTERED'): return 'intake-dir:' + ST[d]
    if p in AIN or d in AIN: return 'asof_inputs'
    if any(p.startswith(x.rstrip('/')) for x in EXTP): return 'external'
    if re.search(r'_state\.json$|/logs/book_[^/]*\.jsonl$|/expected_positions\.json$|_shadow\.jsonl$|/logs/[^/]*\.log$', p): return 'book-state'
    return None

c = Counter(); act = []
for r in csv.DictReader(open(U), delimiter='\t'):
    hp = (r.get('host_path') or '-').strip(); raw = r['path'].strip()
    if CRED.search(raw) or CRED.search(hp): c['credential'] += 1; continue
    if raw.startswith('/out/') and not [h for h in hp.split(';') if h not in ('', '-')]: c['derived-in-pod'] += 1; continue  # Job emptyDir output, rebuilt inside the replay
    hs = [h for h in hp.split(';') if h and h != '-']
    k = next((x for x in map(cover, hs) if x), None) if hs else None
    if k: c[k.split(':')[0]] += 1; continue
    c['ACTION'] += 1; act.append((r['book'], hp if hs else '- (' + raw + ')', r.get('label', '')))
print(dict(c))
g = Counter((b, D.sub('<D>', p)) for b, p, _ in act)
for (b, p), n in sorted(g.items(), key=lambda x: -x[1]): print(f'ACTION {n:>3} {b} | {p}')
