#!/usr/bin/env python3
"""stage-cbx: NEW cboe_index_daily_pit_v1 (SPX, VIX, VIX9D, VIX3M, VIX6M, VVIX daily, one row per value with available_at). The Massive plan refuses I:SPX and
I:VIX, and vix_daily_cboe / spx_daily_cboe answer nothing before our first capture (2026-11-14), so a replay of an earlier day stops (quantum-navigator
56ebead4, quantum-reviewer 7fc8da71). Replaces stage-spxc (signed, never published). stamp_trusted: rows of the first capture carry the modelled release,
date 21:45 ET, the release vix_daily_cboe is registered with. File and builder: gens/stage-cbx. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
import copy
N = 'cboe_index_daily_pit_v1'; v = next(x for x in ds if x['name'] == 'vix_daily_cboe'); assert not any(x['name'] == N for x in ds)
d = copy.deepcopy(v); d['name'] = N; d['key'] = ['symbol', 'date', 'available_at']
d['schema'] = {'symbol': 'string', 'date': 'string', 'open': 'float64', 'high': 'float64', 'low': 'float64', 'close': 'float64',
               'available_at': 'timestamp_us_utc', 'available_basis': 'string', 'xnys_session': 'bool'}
d['stamping'] = {'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': ['symbol', 'date'], 'stamp_trusted': True}
d['frontier'] = {'kind': 'schedule', 'schedule': 'weekdays hourly 17:40-22:40 ET and 07:04 ET, after refresh_cboe.py; new rows only', 'expected_gap_days': 5}
d['revisions'] = {'class': 'versioned', 'from': '2026-11-14'}; d['pit_from'] = '1975-01-02'
d['provenance'] = {'kind': 'fact', 'producer': 'data/registry/builders/cboe_index_daily_pit_v1.py over the Cboe *_History.csv files (refresh_cboe.py). available_at: '
    'dates in our first capture (2026-11-14) = date 21:45 ET, modelled (Cboe posts the close 17:40-21:40 ET), with the value of that capture, so a revision made before '
    '2026-11-14 cannot be seen; later dates and later values = when we first held them. available_basis modelled_backcast marks rows dated before Cboe first published the index (VIX before 2003-09-22, VVIX 2012-03-14, VIX9D 2013-10-01, VIX6M 2013-11-27): '
    'nobody could read those that day. SPX and VVIX: close only. SPX: exchange sessions only, 1999-12-31 missing at the '
    'source. VIX is published on some exchange holidays (xnys_session false).'}
d['planted_future'] = {'key': {'symbol': '__planted__', 'date': '2099-01-01', 'available_at': '2099-01-01T00:00:00Z'}}
d['storage'] = {'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/' + N}; d['entity_col'] = 'symbol'; d.pop('market_wide', None)
ds.insert(ds.index(v), d)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
