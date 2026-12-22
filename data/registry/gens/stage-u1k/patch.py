#!/usr/bin/env python3
"""stage-u1k (on stage-ip b3d754b56162): two new quantum-data lanes for the Symphony direction test (quantum-data 79fff8cd,
thread-quantum-lab-7 710fdf89). plan:P20
pit_universe_top1000_v1: refdata file (fast6c, NAS-path view), 1,500,000 rows 2021-01-04..2026-12-22, sha f87a1f32, no null, no dup key.
  available_at = write time before the open (basis live, from 2026-11-17) else apply_date 08:00 ET (basis backfill, modelled).
nbbo_5m_v1: server5 day=<DAY>/part.parquet, the 5-minute NBBO grid (quote at or before bar_close_ns), 500 tickers x 78 snaps a day
  (day=2024-01-02: 39,000 rows, no dup [ticker, bar_close_ns]); backfill from 2024-01-02 running to 2026-10-30. Dated records: no snapshots."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('b3d754b56162'), live['generation']
ds = live['datasets']; names = {d['name'] for d in ds}
assert 'pit_universe_top1000_v1' not in names and 'nbbo_5m_v1' not in names
SRC = {"endpoint": None, "lane": None, "class": "derived"}
ds.append({"name": "pit_universe_top1000_v1", "publisher": "massive", "owner": "quantum-data",
  "schema": {"apply_date": "date", "ticker": "string", "rank": "int32", "median_dollar_volume": "int64", "median_close": "float64",
             "days_traded": "int32", "available_at": "timestamp_ns_utc", "available_basis": "string"},
  "key": ["apply_date", "ticker"], "event_time_col": "apply_date",
  "stamping": {"asof_cadence": "minute", "avail_col": "available_at"},
  "frontier": {"kind": "schedule", "schedule": "daily ~08:01 ET, one apply_date per session"},
  "revisions": {"class": "immutable"}, "pit_from": "2021-01-04",
  "provenance": {"kind": "computed", "producer": "quantum-feed crates/qf-data/pipeline/refdata-scripts/pit_universe_top1000_pit.py "
     "(2fba3d83a): the daily PIT top-1000 apply-date files as one parquet. available_basis live = observed write time before the open "
     "(from 2026-11-17); backfill = apply_date 08:00 ET (modelled: written later)."},
  "planted_future": {"key": {"apply_date": "2099-01-01", "ticker": "__planted__"}},
  "stores": [{"store": "longterm", "retention_days": None}], "modes": ["live", "replay"], "mode": "reference",
  "storage": {"format": "file", "location": "/mnt/nas/data/code/forks/mcp_polygon/data/refdata", "glob": "pit_universe_top1000_v1.parquet"},
  "entity_col": "ticker", "source": SRC})
ds.append({"name": "nbbo_5m_v1", "publisher": "massive", "owner": "quantum-data",
  "schema": {"ticker": "string", "date": "date", "snap": "string", "has_quote": "bool", "bid": "float64", "ask": "float64",
             "bid_size": "float64", "ask_size": "float64", "mid": "float64", "half_spread_bps": "float64", "quote_ts_ns": "int64",
             "age_ms": "int64", "bar_close_ns": "int64", "locked": "bool", "crossed": "bool"},
  "key": ["ticker", "bar_close_ns"], "event_time_col": "bar_close_ns",
  "stamping": {"asof_cadence": "minute", "avail_col": "bar_close_ns", "avail_unit": "ns"},
  "frontier": {"kind": "schedule", "schedule": "backfill 2024-01-02..2026-10-30 (quantum-data, nbbo-5m-backfill.sh); no daily refresh yet"},
  "revisions": {"class": "immutable"}, "pit_from": "2024-01-02",
  "provenance": {"kind": "computed", "producer": "quantum-feed crates/qf-data/pipeline/refdata-scripts/build_nbbo_snap.py "
     "(runner crates/qf-data/k8s/nbbo-5m-backfill.sh): the NBBO at or before each 5-minute bar close, rebuilt from the vendor's "
     "quotes day file; available = bar_close_ns (basis backfill)."},
  "planted_future": {"key": {"ticker": "__planted__", "bar_close_ns": 4070908800000000000}},
  "stores": [{"store": "longterm", "retention_days": None}], "modes": ["live", "replay"], "mode": "reference",
  "storage": {"format": "file", "location": "/mnt/server5/zquantum/qf-data/nbbo-5m-v1/day=<DAY>", "glob": "part.parquet"},
  "entity_col": "ticker", "source": SRC})
al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'])
