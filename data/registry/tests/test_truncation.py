"""Truncation gate, generic (navigator 035893dd, 12-08; plan:P20): a builder's versions known by t must be decidable from inputs <= t.
Contract a builder opts into: env QF_THROUGH=<YYYY-MM-DD> builds from inputs dated <= that day only; env QF_OUT=<path> writes the output
there instead of refdata. For an entry, the builder is run in full and at each t, into a scratch dir; the versions VISIBLE at t (visible.py,
the one rule) of the full build must equal those of the truncated build, every column compared.
A builder that does not read QF_THROUGH is reported, never passed. Usage: test_truncation.py <entry> <t1> [t2 ...]   (run as a k8s job)"""
import os, sys, json, re, tempfile, subprocess, pandas as pd
H = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, H)
import visible
name, ts = sys.argv[1], sys.argv[2:]
e = next(d for d in json.load(open(f'{H}/registry_v0.json'))['datasets'] if d['name'] == name)
m = re.search(r'builders/([a-z0-9_]+\.py)', e['provenance'].get('producer', '')); assert m, f'{name}: no massive builder named in provenance'
b = f'{H}/builders/{m.group(1)}'; src = open(b).read()
if 'QF_THROUGH' not in src or 'QF_OUT' not in src: print(f'{name}: NOT TRUNCATABLE ({m.group(1)} does not read QF_THROUGH/QF_OUT)'); sys.exit(2)
tmp = tempfile.mkdtemp(prefix='trunc_')
def build(t=None):
    out = f'{tmp}/{t or "full"}.parquet'; env = dict(os.environ, QF_OUT=out); env.pop('QF_THROUGH', None)
    if t: env['QF_THROUGH'] = t
    subprocess.run([sys.executable, b], env=env, check=True, stdout=subprocess.DEVNULL); return pd.read_parquet(out)
full = build(); bad = 0
for t in ts:
    at = f'{t} 23:59'; a = visible.visible(name, full, at, pivot=False); z = visible.visible(name, build(t), at, pivot=False)
    x = a.astype(str).merge(z.astype(str), how='outer', indicator=True); d = x[x._merge != 'both']; bad += len(d)
    print(f'{name} t={t}: visible full {len(a)} | visible truncated {len(z)} | differing {len(d)}')
    if len(d): print(d.head(6).to_string()[:1500])
print('PASS' if not bad else f'FAIL {bad}'); sys.exit(1 if bad else 0)
