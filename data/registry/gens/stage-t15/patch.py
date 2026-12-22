#!/usr/bin/env python3
"""stage-t15: new derived_asof store top1500_dv_median12me_every_close5_pit_v1, the dollar_volume_rank_pit_v1 contract (versions
store; key = [date, rank] + available_at, latest_per [date, rank]). Builder mcp_polygon@7fb7b34 builders/selection_ranks_v1.py
--only d. Parquet sha 932f79a40c9c: 742,500 rows, 495 sessions 2024-12-31..2026-12-21, 1,500 each, type CS only.
quantum-data ASSIGN 85fca8b1 (quantum-navigator 1afd0985). plan:P20"""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'top1500_dv_median12me_every_close5_pit_v1'
INPUTS = ['stock_day_aggs_unadj_pit_v1', 'ticker_snapshots_monthend']
assert N not in old and set(INPUTS) <= set(old)
s = copy.deepcopy({d['name']: d for d in ds}['dollar_volume_rank_pit_v1'])
B = 'data/registry/builders/selection_ranks_v1.py --only d (mcp_polygon@7fb7b34)'
s.update(name=N, pit_from='2024-12-31', revisions={'class': 'versioned', 'from': '2024-12-31'},
    schema={'date': 'timestamp[us]', 'rank': 'int64', 'ticker': 'string', 'type': 'string', 'median_dv': 'float64',
            'window_from': 'timestamp[us]', 'window_to': 'timestamp[us]', 'snap': 'string',
            'available_at': 'timestamp_ns_utc', 'inputs_visible_at': 'int64'},
    key=['date', 'rank', 'available_at'], event_time_col='date',
    stamping={'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': ['date', 'rank']},
    frontier={'kind': 'schedule', 'schedule': 'on rebuild by quantum-data (data/registry/builders/selection_ranks_v1.py --only d); no timed refresh yet'},
    provenance={'kind': 'derived_asof', 'inputs': INPUTS, 'producer': (
     B + ': qf-library TOP1500_DV_MEDIAN12ME_EVERY_CLOSE5 over type CS as a stored list, one per session S: the 12 newest calendar '
     'month-end sessions <= S (window_from..window_to); a ticker qualifies when all 12 first-version unadjusted day bars '
     '(stock_day_aggs_unadj_pit_v1) are present and every close >= 5; rank 1..1500 by median of c * v (median_dv) desc, ties by '
     'ticker asc. type = CS from the newest month-end listing snapshot (ticker_snapshots_monthend, snap) available by the window\'s '
     'bars. available_at = inputs_visible_at = max(visible_at of the window bars and of S\'s bars). Read for D: as_of D open - 1 ns, '
     'lookback_days 7; take the newest date.')},
    planted_future={'key': {'date': '2099-01-01T00:00:00Z', 'rank': 0, 'available_at': '2099-01-01T00:00:00Z'}},
    storage={'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{N}'})
s['market_wide'] = True; s['market_wide_reason'] = 'one ranked list per session for the whole market; the reader filters by rank'
ds.append(s); ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
