#!/usr/bin/env python3
"""stage-opravint: opra_trades_sorted provenance.producer: the 2026-12-28 re-sort from the vendor's revised files (quantum-data/p2qa, 38d0ffd8). Text only.
BASE = registry it goes on. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
NOTE = ("Sorted from the vendor's current files. 115 sessions between 2025-10-13 and 2026-12-21 were re-sorted on 2026-12-28 from the vendor's revised files. "
        "The vendor removed most trades before 09:30 ET from them on purpose, because it held only part of those sessions. Where the revised file has no trade "
        "before 09:30 ET for a session, exchange and underlying, the trades from our earlier copy are carried over: 6,240,257 trades on 114 sessions. Carried "
        "trades have whole-millisecond times and are a partial record, so do not read a missing early trade as no trade. A session whose revised file has some "
        "early trades for a pair, but fewer than our earlier copy, is not replaced without quantum-navigator's yes. Exception: 2026-11-23 is still our earlier "
        "copy, which counts some trades twice: SPY from 10:42 to 10:58 ET, and 11 stocks on exchanges 300 and 302 before 09:30 ET. It is to be "
        "replaced by the same rule.")
if __name__ == '__main__':
    live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
    old = {d['name']: Q.entry_sha256(d) for d in ds}
    p = next(d for d in ds if d['name'] == 'opra_trades_sorted')['provenance']; assert 're-sorted' not in p['producer']; p['producer'] += '. ' + NOTE
    rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == {'opra_trades_sorted'}
    out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
    Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
    open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
    print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
