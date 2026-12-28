#!/usr/bin/env python3
"""stage-oirank: options_oi_rank_pit_v1 provenance, holiday captures and serving time (thread-quantum-data-14 c967e519). Text only. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'options_oi_rank_pit_v1'
S = [("A session is ranked once: contracts first seen in a market holiday's repeat capture are in options_oi_contract_daily_v1 and not ranked for that session.",
      "A session is ranked once. A capture taken on a day with no exchange session is never a source for either table; the session before a holiday comes from the next trading day's capture (2026-11-25 from 11-27, 2026-12-24 from 12-28)."),
     ("Replay serves a session from its stored time, about 08:05 ET;",
      "Replay serves a session from its stored time, when that morning's capture was taken (08:17 ET on 2026-12-28, 08:37 ET on 2026-11-27);")]
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; p = next(d for d in ds if d['name'] == N)['provenance']
for a, b in S:
    assert p['producer'].count(a) == 1; p['producer'] = p['producer'].replace(a, b)
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert [r[0] for r in rows] == [N]
prev = open(os.path.dirname(os.environ['BASE']) + '/entries_to_sign.tsv').read().splitlines()[1:] if os.environ.get('BASE') else []
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(x + '\n' for x in prev) + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
