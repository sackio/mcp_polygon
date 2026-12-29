#!/usr/bin/env python3
"""stage-estborrow: two changed entries of quantum-data, taken byte for byte from its signed files (quantum-data 723c8ae4, 12-29).
benzinga_estimates_pit_v1: revisions.outages. qd__borrow_daily_v1: versioned table, outages, coverage note. BASE = registry it goes on. plan:P20"""
import hashlib, json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); S = '/mnt/store/zquantum/qf-data/staging/'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
rows = []
for name, f, fsha, old, new in (
        ('benzinga_estimates_pit_v1', 'est-1229/entry-outages.json', 'bbd29a16b0b4da62', 'd8842f0662136fdd', 'dc89fc62bc9c78e5'),
        ('qd__borrow_daily_v1', 'borrow-1229/entry-3.json', 'e10b269d13f6f2cd', 'ff5e8eb9ddf4fca8', '7686261870c64896')):
    b = open(S + f, 'rb').read(); assert hashlib.sha256(b).hexdigest().startswith(fsha), f
    i = next(i for i, d in enumerate(ds) if d['name'] == name); e = json.loads(b)
    assert e['name'] == name and Q.entry_sha256(ds[i]).startswith(old), name
    h = Q.entry_sha256(e); assert h.startswith(new), name
    ds[i] = e; rows.append(f'{name}\t{h}\tchanged\n'); print(name, h)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(rows))
print('gen', live['generation'][:12], '->', out['generation'], len(ds))
