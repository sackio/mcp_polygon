#!/usr/bin/env python3
"""stage-joined (quantum-navigator 1e097ecdb, quantum-reviewer 21674243): the two tables that write 'EWG,VGK' say so with the serving field `joined`.
Entry signatures do not change. ONLY after every reader of the registry runs 1e097ecdb or later: an older schema refuses the WHOLE registry. BASE = registry it goes on. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); T = ('econ_numbers_benzinga_v1', 'sec_nt_live_v1')
if __name__ == '__main__':
    assert 'joined' in Q.SERVING_FIELDS
    live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
    old = {d['name']: Q.entry_sha256(d) for d in ds}; hit = [d for d in ds if d['name'] in T]; assert len(hit) == 2
    for d in hit: assert 'joined' not in d; d['joined'] = {'tickers': ','}
    assert all(Q.entry_sha256(d) == old[d['name']] for d in ds)
    out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
    Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
    open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n')
    print('gen', live['generation'][:12], '->', out['generation'])
