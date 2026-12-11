#!/usr/bin/env python3
"""stage-bzav: report-time availability backfill (quantum-data p1b5, refdata-scripts/benzinga_earnings_backfill_avail.py).
benzinga_earnings_vintages_v1: gains available_at; avail_col landed_at -> available_at (fallback dropped: 0 nulls). Baseline rows whose event
preceded the 11-09 capture and are unchanged across vintages AND agree with the 09-30 dump get max(report time, last_updated); all others = landed_at
(0 rows later than landed_at). pit_from 2026-11-15 -> 2017-01-04 (earliest available_at).
earnings_calendar_pit_v1: +196,859 report_time_backfill rows; schema gains avail_basis; pit_from 2026-10-21 -> 2017-01-04.
stamp_trusted on both: snapshot store keeps report-time rows (not floored at capture), newest capture retracts any stamp it no longer holds (build_versions _retract_trusted). Files: vintages sha256 a83ae511..., calendar 0e49a7d6... (recompute after quantum-reviewer REJECT 0f9ad18: split-adjusted EPS rewritten later). Also options_oi_contract_daily_v1 storage location .../options_oi_snapshot/YYYY -> .../options_oi_snapshot, glob */*.parquet. Patched onto the live gen. plan:P20 (quantum-data/p1b5)."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
NOTE = (" REPORT-TIME BACKFILL (quantum-data p1b5): rows before live capture are visible at max(reported date+time ET, last_updated), capped at landed_at, only when unchanged"
        " across vintages and confirmed by the 09-30 Benzinga dump; every other row is visible at landed_at.")
v = next(x for x in ds if x['name'] == 'benzinga_earnings_vintages_v1')
v['schema'] = {**v['schema'], 'available_at': 'timestamp_ns_utc'}
v['stamping'] = {k: val for k, val in v['stamping'].items() if k != 'avail_fallback'} | {'avail_col': 'available_at', 'stamp_trusted': True}
v['pit_from'] = '2017-01-04'; v['provenance']['producer'] += NOTE
c = next(x for x in ds if x['name'] == 'earnings_calendar_pit_v1')
c['schema'] = {**c['schema'], 'avail_basis': 'string'}
c['stamping'] = {**c['stamping'], 'stamp_trusted': True}
c['pit_from'] = '2017-01-04'; c['provenance']['producer'] += NOTE + " avail_basis='report_time_backfill' on those rows, null on builder rows."
o = next(x for x in ds if x['name'] == 'options_oi_contract_daily_v1')   # quantum-data 46fc0701: literal YYYY dir matched no files
o['storage'] = {**o['storage'], 'location': '/mnt/overflow/massive/options_oi_snapshot', 'glob': '*/*.parquet'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
