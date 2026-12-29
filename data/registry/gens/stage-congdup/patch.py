#!/usr/bin/env python3
"""stage-congdup (p1h9, quantum-navigator 7a57686b): congress_trades_v2 keeps identical rows of one filing as separate trades. The refill (refill.py) adds 912
repeat rows and 272 trades never held, all public before our 2026-12-29 pull, so the reviewed one-time backfill window moves to this build. BASE = registry it goes on. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
UNTIL, FROM = '2026-12-30T05:00:00Z', '2026-12-30'
TXT = (' Identical rows of one filing are separate trades: the first keeps its trade_id, the 2nd and later end in -2, -3. Until the 2026-12-29 build only the first was kept; '
       'that build added 912 such rows (289 filings, 2014-2026) and 272 trades not held before (15 Senate filings of 2015-05..2016-01, and 205 of the 703 rows of House filing fda235b3 of 2026-07-21), '
       'each at the public time of its filing; a repeat row is never shown before its first.')
if __name__ == '__main__':
    live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
    old = {d['name']: Q.entry_sha256(d) for d in ds}
    d = next(d for d in ds if d['name'] == 'congress_trades_v2'); p = d['provenance']; assert 'separate trades' not in p['producer']; p['producer'] += TXT
    assert d['stamping']['computed_backfill_until'] == '2026-12-25T23:30:50Z' and d['revisions']['from'] == '2026-12-26'
    d['stamping']['computed_backfill_until'] = UNTIL; d['revisions']['from'] = FROM
    rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == {'congress_trades_v2'}
    out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
    Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
    open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
    print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
