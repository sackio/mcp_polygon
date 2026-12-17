#!/usr/bin/env python3
"""stage-smc: symphony_market_core_v1, quantum-data's Symphony market-core input table, served by store:data for live Symphony
(quantum-navigator ASSIGN 12-17 14:23Z, Ben #quantum-navigator 14:13Z; quantum-data ASSIGN 14:24Z). plan:P20
  source /mnt/nas/data/quantum/refdata/symphony/market_core_v1.parquet, rewritten in place weekdays 07:25 ET (qd-symphony-market-core)
  key date (session D), event_time date; avail_col available_at (row stamp, >= knowable_at on all rows) + avail_offset_s 60:
  the 12-16 row is stamped 12:25:31.0968Z, file mtime 12:25:31.1061Z (stamp before the file existed; quantum-reviewer REFUSED v1, 96fc027)
  available_at is the real write time (07:25 ET run, ~12:25Z) only from the row of 2026-12-02 (stamped 12-03 12:25Z); earlier rows carry
  rule stamps (D+1 11:00Z, D+1 06:05Z) -> pit_from 2026-12-03. Restatements of old rows keep their stamp in the file; the versions store
  records them from its first build on (revisions versioned)."""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
assert 'symphony_market_core_v1' not in old
SRC = '/mnt/nas/data/quantum/refdata/symphony/market_core_v1.parquet'
SCHEMA = {'date': 'timestamp[us]', 'z63': 'float64', 's21': 'float64', 'baa': 'float64', 'medz': 'float64', 'medz_n': 'int64',
          'absorption_ratio': 'float64', 'stock_bond_corr_63': 'float64', 'slope_10y3m': 'float64', 'uup_ret_63': 'float64',
          'knowable_at': 'timestamp_ns_utc', 'available_at': 'timestamp_ns_utc', 'version': 'string'}
import pyarrow.parquet as pq
assert sorted(pq.read_schema(SRC).names) == sorted(SCHEMA), pq.read_schema(SRC).names
e = copy.deepcopy(next(d for d in ds if d['name'] == 'symphony_market_v13'))
e.update(name='symphony_market_core_v1', owner='quantum-data', schema=SCHEMA,
         stamping={'avail_col': 'available_at', 'avail_offset_s': 60, 'asof_cadence': 'minute', 'period_col': 'date'},
         frontier={'kind': 'schedule', 'schedule': 'Mon-Fri 07:25 America/New_York (CronJob qd-symphony-market-core)'},
         revisions={'class': 'versioned', 'from': '2026-12-03'}, pit_from='2026-12-03',
         provenance={'kind': 'computed', 'producer': 'quantum-data Symphony market-core inputs (symphony-v1.2.2-inputs), written by '
                     'qd-symphony-market-core to ' + SRC + '; available_at = write time of the run that first carried the row from '
                     '2026-12-03 (earlier rows: rule stamps); served at available_at + 60 s (the writer stamps up to ~10 ms before the file exists, quantum-reviewer 96fc027)'},
         storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/symphony_market_core_v1'},
         value_kind={k: 'number' for k in SCHEMA if k not in ('date', 'knowable_at', 'available_at', 'version')})
ds.append(e); ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
