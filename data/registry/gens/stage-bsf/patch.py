#!/usr/bin/env python3
"""New entry benzinga_surprise_firstseen_v1 (quantum-data 12-10, thread-quantum-navigator-5 p1dw, plan:P20): Benzinga
earnings surprise per (benzinga_id, metric) as the fundamentals desk defines it. Estimate = last value visible strictly
before the print; actual = first-seen, never revised; available_at = minute-ceil(max(first_seen, landed_at of the vintage carrying the actual)); estimate readable before the print (reviewer REFUSED ce91f8027724). Derived from benzinga_earnings_vintages_v1
(our captures, pit_from 2026-11-15). Producer quantum-feed crates/qf-data/pipeline/refdata-scripts/benzinga_surprise_firstseen.py.
Drops per year in refdata/benzinga_surprise_firstseen_v1.parquet.drops.json. Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'benzinga_surprise_firstseen_v1'
assert N not in old
ds.append({
 "name": N, "publisher": "quantum-data", "owner": "quantum-data",
 "schema": {"benzinga_id": "string", "metric": "string", "ticker": "string", "fiscal_period": "string", "fiscal_year": "int64",
            "print_at": "timestamp_ns_utc", "estimate": "float64", "estimate_visible_at": "timestamp_ns_utc", "actual": "float64",
            "surprise": "float64", "surprise_pct": "float64", "first_seen": "timestamp_ns_utc", "source_landed_at": "timestamp_ns_utc", "available_at": "timestamp_ns_utc"},
 "key": ["benzinga_id", "metric"], "event_time_col": "print_at",
 "stamping": {"asof_cadence": "minute", "avail_col": "available_at"},
 "frontier": {"kind": "schedule", "schedule": "follows benzinga_earnings_vintages_v1 captures (~06:50 and ~17:50 America/New_York)", "max_age_s": 129600},
 "revisions": {"class": "immutable"}, "pit_from": "2026-11-15",
 "provenance": {"kind": "computed", "producer": "quantum-feed@f38697e10 crates/qf-data/pipeline/refdata-scripts/benzinga_surprise_firstseen.py from benzinga_earnings_vintages_v1 (landed_at, else captured_at + 900 s)"},
 "planted_future": {"key": {"benzinga_id": "__planted__", "metric": "__planted__"}},
 "stores": [{"store": "longterm", "retention_days": None}], "modes": ["live", "replay"], "mode": "reference",
 "storage": {"format": "versions", "location": f"/mnt/db/quantum/qf-data/asof/{N}"}, "entity_col": "ticker",
 "value_kind": {"estimate": "number", "actual": "number", "surprise": "number", "surprise_pct": "number"}})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
