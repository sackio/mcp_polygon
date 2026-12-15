#!/usr/bin/env python3
"""stage-ls (massive p0tz, plan:P20): L_store as a versioned registry constant. avail_offset_s on the four tape lanes the replay
publisher serves from vendor time columns, so replay available_at = vendor time + L_store (quantum-feed store_tape
AVAIL_OFFSET_NS, test_avail_offsets_match_the_registry). MEASURED 12-15 RTH, two probes of qe relay subjects tape.live.<store>
(17:42Z 10 min, 17:58Z 5 min): vendor time -> a NATS subscriber holding the frame; offset = max over both, rounded up to 0.1 s.
  trades, tape (stocks trades, sip_timestamp): max 558 ms -> 0.6   quotes (stocks quotes): max 656 ms -> 0.7
  opra_trades_sorted (options trades): max 532 ms -> 0.6"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
L = {'trades': 0.6, 'tape': 0.6, 'quotes': 0.7, 'opra_trades_sorted': 0.6}
BASIS = ('; L_store avail_offset_s (massive p0tz 12-15): max vendor-time -> live-subscriber lag over two RTH probes of the qe relay '
         '(stocks trades 558 ms, quotes 656 ms, options trades 532 ms), rounded up to 0.1 s')
for n, v in L.items():
    e = next(d for d in ds if d['name'] == n)
    assert not e['stamping'].get('avail_offset_s'), (n, e['stamping'])
    e['stamping'] = dict(e['stamping'], avail_offset_s=v)
    e['provenance'] = dict(e['provenance'], producer=e['provenance']['producer'] + BASIS)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
