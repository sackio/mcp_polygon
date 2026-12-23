#!/usr/bin/env python3
"""stage-fo (on stage-sr 23a3966cc0b9), plan:P20:
1. option_chain_snap_v1 avail_col available_at_utc -> visible_at_utc, + option_chain_snap_tenor_v1 / option_chain_snap_tenor_long_v1
   (new, same rule; massive/p14q, quantum-data 7d7d9f3d). visible_at_utc = knowable_at_utc where knowable_basis = BACKFILL-SESSION, else
   available_at_utc; restamped in every held file (job qd-restamp-visible-1222b; quantum-feed qd/oc-visible 6a71f8c0b, chain24).
   Measured 12-22 on 2022-03-07 (oldest), 2023-06-15 and 2026-12-21 files of all three: visible_at_utc present, <= available_at_utc on
   every row, key [session, snap, underlying, contract] unique.
2. factor_fund_pit_v1 (new, quantum-data 2b08a426, for thread-quantum-navigator-2 a5274d80): 669 rows measured 12-22, 7 factors,
   window_end 2016-03-31..2026-11-30, key [factor, window_end] unique, 105 no_candidate_in_window rows with fund null."""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('23a3966cc0b9'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
names = {d['name'] for d in ds}
assert not names & {'option_chain_snap_tenor_v1', 'option_chain_snap_tenor_long_v1', 'factor_fund_pit_v1'}
RULE = ('. visible_at_utc (2026-12-22, quantum-data 7d7d9f3d; quantum-feed qd/oc-visible 6a71f8c0b) = knowable_at_utc where knowable_basis = '
        'BACKFILL-SESSION (a backfilled session is the vendor record of its quote time), else available_at_utc (FILE-MTIME, REQUEST-TIME); '
        'restamped in every held file by job qd-restamp-visible-1222b, and written by the nightly job once chain24 deploys (until then '
        'quantum-data reruns --restamp-visible after each night). avail_col is visible_at_utc.')
RULE += (" BACKFILL-SESSION rows' contract set is the vendor as_of=D list pulled after D, revised after the fact (quantum-reviewer "
         '3bc5964); only rows from 2026-11-18 have an on-D contract set.')   # sign condition, quantum-reviewer 1044678
oc = next(d for d in ds if d['name'] == 'option_chain_snap_v1')
assert oc['stamping']['avail_col'] == 'available_at_utc' and 'visible_at_utc' not in oc['schema']
oc['schema']['visible_at_utc'] = 'timestamp_ns_utc'; oc['stamping']['avail_col'] = 'visible_at_utc'
oc['provenance']['producer'] += RULE + ' Rows 12-22: BACKFILL-SESSION 2,701,066, FILE-MTIME 18,464, REQUEST-TIME 39,880 (1,205 files).'
for n, d, cnt, roles in (('option_chain_snap_tenor_v1', 'option-chain-snap-tenor-v1', 'BACKFILL-SESSION 6,622,246, FILE-MTIME 32,142, REQUEST-TIME 131,030', 'carry, h5, d30'),
                         ('option_chain_snap_tenor_long_v1', 'option-chain-snap-tenor-long-v1', 'BACKFILL-SESSION 5,499,626, FILE-MTIME 25,460, REQUEST-TIME 115,420', 'carry, d60, d90')):
    e = copy.deepcopy(oc); e['name'] = n
    e['schema'] = {'role': 'string', 'iv_band': 'float64', 'iv_date': 'date32', **oc['schema']}
    e['storage'] = {'format': 'file', 'location': f'/mnt/server4_store/zquantum/qf-data/{d}/YYYY/MM', 'glob': '<DAY>.parquet'}
    e['provenance']['producer'] = (f'quantum-data {d} nightly job: /mnt/server4_store/zquantum/qf-data/{d}/YYYY/MM/<DAY>.parquet, snap 1555 ET, '
        f'the option_chain_snap_v1 job\'s tenor selection: role = comma-joined roles a contract fills ({roles}), iv_band / iv_date = the IV '
        f'band and its date used to pick strikes. One file per session, written once. available_at_utc = file mtime' + RULE + f' Rows 12-22: {cnt} (1,205 files).')
    ds.append(e)
ff = {'name': 'factor_fund_pit_v1', 'publisher': 'massive', 'owner': 'quantum-data', 'key': ['factor', 'window_end'],
      'schema': {'factor': 'string', 'fund': 'string', 'basis': 'string', 'median_dollar_volume': 'float64', 'n_obs': 'int64',
                 'n_candidates': 'int64', 'window_end': 'timestamp[ns]', 'inputs_visible_at': 'int64', 'available_at': 'timestamp_ns_utc'},
      'event_time_col': 'window_end',
      'stamping': {'asof_cadence': 'daily', 'avail_col': 'available_at', 'latest_per': ['factor']},
      'frontier': {'kind': 'schedule'}, 'revisions': {'class': 'versioned', 'from': '2026-12-22'}, 'pit_from': '2016-03-31',
      'provenance': {'kind': 'derived_asof', 'inputs': ['ticker_sector_pit_v1', 'levinv_map_pit_v1', 'dollar_volume_rank_pit_v1'],
                     'producer': 'quantum-feed crates/qf-data/pipeline/refdata-scripts/factor_fund_pit.py (qd/factor-fund 55588417c); owner quantum-data; '
                     'file /mnt/store/zquantum/qf-data/refdata/factor_fund_pit_v1/factor_fund_pit_v1.parquet (server5). At each completed month-end, '
                     'among funds whose stated factor (ticker_sector_pit_v1.etf_stated_factor, lower-cased, spaces -> _) is visible and that are not '
                     'lev/inv in levinv_map_pit_v1, the largest median ETF dollar volume over the 63 dollar_volume_rank_pit_v1 sessions ending there '
                     '(a session absent from dvr counts 0); held to the next month-end. basis median_dv63_monthend | no_candidate_in_window (fund '
                     'null). available_at = max visible_at of every input row used. Factors: value, growth, low_volatility, quality, momentum, size, '
                     'high_beta (Symphony roles ^momentum/^value/^quality/^low_volatility/^size).'},
      'planted_future': {'key': {'factor': '__planted__', 'window_end': '2099-01-01'}},
      'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live', 'replay'], 'mode': 'reference',
      'storage': {'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/factor_fund_pit_v1'},
      'entity_col': 'factor', 'source': {'endpoint': None, 'lane': None, 'class': 'derived'}}
ds.append(ff)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
