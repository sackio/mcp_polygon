#!/usr/bin/env python3
"""stage_replay_share: copy what cloud replay books read from the registry onto the server7 replay share (R/massive/).
Ben 11-24 12:16: cloud nodes reach only server7 /mnt/s7bulk/quantum/replay (read-only tunnel); massive mediates replay data.
Claim massive/s7bulk-replay-massive-rw (cluster 11-24). Window = alpaca/p0jv year-back: 2025-10-30..2026-10-29.

Layout mirrors the repo so load.py/asof.py work unchanged from R/massive/data/registry (they locate data relative to themselves):
  <out>/data/registry/{load.py,asof.py,visible.py,...,registry_v0.json,meta.json,external.json,asof_inputs.tsv}
  <out>/data/refdata/<file>                      every registry dataset some consumer file looks up (publisher massive)
  <out>/data/refdata/_snapshots/<name>/          captures with capture_at in the window + the newest before it, plus
                                                  _captures.tsv/_prefixes.tsv/_append_log (as-of reads stay exact)
Idempotent: a file whose size+mtime already match is skipped. --dry-run prints counts and bytes only.
Usage: stage_replay_share.py --out /out [--dry-run]   (run from anywhere; reads /mnt/nas/data/code/forks/mcp_polygon)"""
import argparse, glob, json, os, shutil, sys
R = '/mnt/nas/data/code/forks/mcp_polygon/data/'
W0, W1 = '2025-10-30', '2026-10-29T23:59:59+00:00'
ap = argparse.ArgumentParser(); ap.add_argument('--out', required=True); ap.add_argument('--dry-run', action='store_true')
a = ap.parse_args()
plan = []   # (src, rel)
for f in sorted(glob.glob(R + 'registry/*.py')) + [R + 'registry/' + x for x in
        ('registry_v0.json', 'meta.json', 'external.json', 'asof_inputs.tsv', 'rest_endpoints.json')]:
    if os.path.isfile(f): plan.append((f, os.path.relpath(f, os.path.dirname(R.rstrip('/')))))
cat = {d['name']: d for d in json.load(open(R + 'registry/registry_v0.json'))['datasets']}
meta = json.load(open(R + 'registry/meta.json'))
want = set()
for p in glob.glob(R + 'registry/consumers/*.json'):
    for x in json.load(open(p)).get('lookup', []):
        pub, n = x.split('/', 1)
        if pub == 'massive': want.add(n)
for n in sorted(want):
    v = meta.get(n) or {}
    src = R + (v.get('path') or f'refdata/{n}.parquet')
    if os.path.isfile(src): plan.append((src, os.path.relpath(src, os.path.dirname(R.rstrip('/')))))
    sd = R + 'refdata/_snapshots/' + n + '/'
    cap = sd + '_captures.tsv'
    if not os.path.isfile(cap): continue
    rows = [l.rstrip('\n').split('\t') for l in open(cap) if l[:2] == '20']
    before = [r for r in rows if r[0] < W0]
    keep = {r[1] for r in rows if W0 <= r[0] <= W1} | ({before[-1][1]} if before else set())
    if os.path.isfile(sd + '_append_log') and rows:
        keep = {rows[-1][1]}    # superseded captures deleted 11-24; newest + _prefixes.tsv answers every as-of (asof.py)
    for fn in sorted(keep) + ['_captures.tsv', '_prefixes.tsv', '_append_log']:
        if os.path.isfile(sd + fn): plan.append((sd + fn, os.path.relpath(sd + fn, os.path.dirname(R.rstrip('/')))))
# options contract reference by as-of date (quantum-navigator 11-24 22:21, REST-ASOF-UNVERIFIED): staged whole, every as_of dir
for f in sorted(glob.glob(R + 'refdata/options_contracts/as_of=*/*')):
    if os.path.isfile(f) and not f.endswith('.part'): plan.append((f, os.path.relpath(f, os.path.dirname(R.rstrip('/')))))
tot = sum(os.stat(s).st_size for s, _ in plan); cp = 0; sk = 0
print(f'plan {len(plan)} files {tot/1e9:.1f} GB; datasets looked up {len(want)}', flush=True)
if a.dry_run: sys.exit(0)
for s, rel in plan:
    d = os.path.join(a.out, rel); st = os.stat(s)
    if os.path.exists(d) and os.stat(d).st_size == st.st_size and int(os.stat(d).st_mtime) == int(st.st_mtime): sk += 1; continue
    os.makedirs(os.path.dirname(d), exist_ok=True)
    shutil.copyfile(s, d + '.part'); os.utime(d + '.part', (st.st_atime, st.st_mtime)); os.replace(d + '.part', d); cp += 1
open(os.path.join(a.out, 'STAGED.json'), 'w').write(json.dumps({'window': [W0, W1[:10]], 'files': len(plan), 'bytes': tot,
    'copied': cp, 'skipped': sk, 'source': R}, indent=1) + '\n')
print(f'copied {cp} skipped {sk}', flush=True)
