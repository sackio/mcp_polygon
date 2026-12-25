#!/usr/bin/env python3
"""stage-guid2: guidance_surprise_pit_v1 gains use_session (owner quantum-data, ffe180e1). entry_us.json copied unchanged as entry_in.json. Runs on live; stops if the live entry is not WAS. META=1 updates the external.json and catalog.json rows (under flock /tmp/wdcat.lock). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); x = json.load(open(f'{G}/entry_in.json')); e, c = x['entry'], x['catalog']; n = e['name']; WAS = 'f192ec7f4ac40d4dcbe56882249c0b2710ce25ce8e9cebea250d410a4cd68c09'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; i = next(k for k, d in enumerate(ds) if d['name'] == n); assert n == 'guidance_surprise_pit_v1' and Q.entry_sha256(ds[i]) == WAS
old = ds[i]; print('changed keys', [k for k in set(old) | set(e) if old.get(k) != e.get(k)], 'new columns', set(e['schema']) - set(old['schema'])); print('provenance keys', [k for k in e['provenance'] if e['provenance'][k] != old['provenance'].get(k)])
ds[i] = e; al = live.get('aliases') or {}; out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}; Q.validate(out); h = Q.entry_sha256(e)
json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False); open(f'{G}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{n}\t{h}\tchanged\n'); print('gen', out['generation'], h)
if os.environ.get('META'):
    for f, esc in (('external.json', False), ('catalog.json', True)):
        j = json.load(open(f'{R}/{f}')); next(d for d in (j if f[0] == 'e' else j['datasets']) if d['name'] == n).update(c)
        open(f'{R}/{f}.g2', 'w').write(json.dumps(j, indent=1, ensure_ascii=esc)); os.replace(f'{R}/{f}.g2', f'{R}/{f}'); print('updated', f)
