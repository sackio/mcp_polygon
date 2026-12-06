#!/usr/bin/env python3
"""Stage gen pc5 (12-06, massive/pc5 + massive/p77, plan:P2): NEW stream entries trades, quotes, tape, masks_wire_v1,
desk_signal_fires_wire_v1 (storage.format stream, mode event, storage.live nats://<subject>).
These have no catalog.json entry, so registry_v0.py does not export them (it exports catalog entries, rest_datasets and
captures only). Each entry is built here the way registry_v0.py builds a rest_datasets entry ({name, publisher, owner,
schema: _schema, **strip(overlay)}), validated against the entry schema, and added to the LIVE registry (targeted gen:
every live entry untouched; live aliases carried). Needs qfdata >= 9f4ec8f93 (QF_PIPELINE). Writes registry_v0.json and
entries_to_sign.tsv here. Usage: QF_PIPELINE=<qfdata pipeline dir> stage.py"""
import json, os, sys
import jsonschema
R = '/mnt/nas/data/code/forks/mcp_polygon/data/registry'; G = R + '/gens/stage-pc5'
sys.path.insert(0, os.environ.get('QF_PIPELINE', '/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline'))
from qfdata.asof import registry as Q
def strip(o): return {k: strip(v) for k, v in o.items() if not k.startswith('_')} if isinstance(o, dict) else o
ov = json.load(open(f'{G}/overlays.json'))
ent_schema = {**Q.SCHEMA['$defs']['entry'], '$defs': Q.SCHEMA['$defs']}
st = {}
for n, src in ov.items():
    e = {'name': n, 'schema': src['_schema'], **strip(src)}
    jsonschema.validate(e, ent_schema); st[n] = e
live = json.load(open(f'{R}/registry_v0.json'))
clash = [n for n in st if n in {d['name'] for d in live['datasets']}]
if clash: sys.exit(f'already live: {clash}')
ds = sorted(live['datasets'] + list(st.values()), key=lambda d: d['name'])
al = live.get('aliases')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al) if al else Q.generation(ds), 'datasets': ds, **({'aliases': al} if al else {})}
Q.validate(out)
json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for n in st: fh.write(f"{n}\t{Q.entry_sha256(st[n])}\tnew\n")
print('gen', out['generation'], 'datasets', len(ds), 'live', len(live['datasets']), 'base', live['generation'][:12])
print(open(f'{G}/entries_to_sign.tsv').read())
