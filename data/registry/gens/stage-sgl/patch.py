#!/usr/bin/env python3
"""stage-sgl (on f2266aa5dc43): NEW symphony_group_letters_time5m_v1 (quantum-data 988c2fb3, thread-quantum-library-13 4b6d554e). plan:P20
server5 date=<DAY>/time_5m.parquet, 119 files 2026-07-06..2026-12-21, 387,209 rows (266,229 with a letter), 17 groups, one schema, no dup key,
rows == manifest on every day. Shape of nbbo_5m_v1. The files have no asof_late column (symphony_ticker_v1 has one), so the late backfill is
stated in provenance. _state/ and _inputs/ are outside the date=<DAY> location."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('f2266aa5dc43'), live['generation']
ds = live['datasets']; N = 'symphony_group_letters_time5m_v1'
assert N not in old
ds.append({"name": N, "publisher": "massive", "owner": "quantum-data",
  "schema": {"close_ts_ns": "int64", "grouping": "string", "group": "string", "members": "int32", "index": "float64",
             "median_z": "float64", "code": "string"},
  "key": ["close_ts_ns", "grouping", "group"], "event_time_col": "close_ts_ns",
  "stamping": {"asof_cadence": "minute", "avail_col": "close_ts_ns", "avail_unit": "ns"},
  "frontier": {"kind": "schedule", "schedule": "static backfill 2026-07-06..2026-12-21; no daily writer yet"},
  "revisions": {"class": "immutable"}, "pit_from": "2026-07-06",
  "provenance": {"kind": "computed", "producer": "library-13 Symphony group letters (code 44b4ee4e, script 7b55c57a749e): 5-minute letters for "
     "11 sectors and 6 factors, computed from bars up to each close. code null = no letter. available = close_ts_ns is MODELLED, not observed: "
     "every row is a late backfill (asof_late = true for all rows; no such column in the files) written 2026-12-23. Sector membership is the "
     "quantum-data export sha256 24b41eff, itself written 2026-12-23 (each sector starts on the day it became public); the live daily sector layers still "
     "read the older membership file, so a day's members can differ. Half day 2026-11-27 has no bars from 13:10 to 16:00 ET. "
     "Each day has a manifest.json with the refused groups."},
  "planted_future": {"key": {"close_ts_ns": 4070908800000000000, "grouping": "__planted__", "group": "__planted__"}},
  "stores": [{"store": "longterm", "retention_days": None}], "modes": ["live", "replay"], "mode": "reference",
  "storage": {"format": "file", "location": "/mnt/server5/zquantum/qf-data/symphony-group-letters-v1/date=<DAY>", "glob": "time_5m.parquet"},
  "entity_col": "group", "value_kind": {"code": "code"}, "source": {"endpoint": None, "lane": None, "class": "derived"}})
al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'])
