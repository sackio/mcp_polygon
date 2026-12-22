#!/usr/bin/env python3
"""stage-al (on stage-cd 0ae6dc475710): aliases verbatim from quantum-data (plan:P20).
- aliases_1222.json sha 7cc7d41c (massive/p13h, navigator b0f428f2 + a8175288): 78 aliases.
- event_aliases_all_1222.json sha bfd958f7 (massive/p13n, navigator bfe85a8a; quantum-data d76b3f49 repointed event:dividend -> dividends_pit_v1 and event:ipo -> ipo_events_v1 for quantum-reviewer 5737654): all 108 event:* aliases, with known; applied after
  the 78, so it wins on the 2 keys where the two files differ (it replaces the earlier event file).
- total_returns_daily_v1 frontier.expected_gap_sessions 1 (p13h follow-up). Schema fields known / expected_gap_sessions are on
  quantum-feed master fb307a829."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('0ae6dc475710'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {}); al0 = dict(al)
al.update(json.load(open(f'{G}/aliases_1222.json'))); al.update(json.load(open(f'{G}/event_aliases_all_1222.json')))
next(d for d in ds if d['name'] == 'total_returns_daily_v1')['frontier']['expected_gap_sessions'] = 1
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
ch = [k for k in al if al0.get(k) != al[k]]
print('gen', out['generation'], 'aliases changed/new', len(ch), 'new', sum(k not in al0 for k in ch)); print(open(f'{G}/entries_to_sign.tsv').read())
