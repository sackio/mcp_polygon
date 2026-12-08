#!/usr/bin/env python3
"""Signed gen (12-08, quantum-reviewer c02773fa): vix/vix3m/vix9d release XNYS bdays 0 at 21:45 ET (was 16:15 in a3f45273d7de). The Cboe
history CSV is the vendor file live reads; measured over 12 sessions (vix_daily_cboe captures, refresh_cboe-evening at :40 17-22 ET) it
first carries a session's close at the 21:40 ET run, never the 20:40 one; Massive I:VIX is 403 on this account. Publication time under a9b
= ~21:00 ET, so 21:45 is when live can first serve it (3-way parity). refresh_cboe 447abee logs each first-seen run and FLAGs one later
than 21:45. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
for n in ('vix_daily_cboe', 'vix3m_daily_cboe', 'vix9d_daily_cboe'):
    st = by[n]['stamping']; assert st['release'] == {'calendar': 'XNYS', 'bdays': 0, 'at': '16:15:00'}, n
    st['release'] = {'calendar': 'XNYS', 'bdays': 0, 'at': '21:45:00'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
