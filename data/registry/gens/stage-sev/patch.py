#!/usr/bin/env python3
"""New entry security_events_pit_v1 (quantum-data 12-10, navigator ASSIGN quantum-data/p1ei, plan:P20): one row per symbol
status change (rename, delist), so the fund-book host resolves "this symbol's status as of t". Provenance derived_asof
(quantum-navigator 12-10 05:17Z): inputs are versions stores only, each row's visible_at/available_at = max over its input rows,
never floored to the capture. rename = ticker_renames_pit_v1 (store visible_at); delist = exchange_listing_notices_v2 Form 25
(store visible_at, effective_date = filedDate); delist = ticker_snapshots_monthend delisted_utc where no Form 25 exists for the
same (cik, symbol) within 31 days, available_at = cik_ticker_monthend_pit_v1's available_at for the first month-end snapshot
carrying it (signed quantum-reviewer@c9b2661). Producer quantum-feed crates/qf-data/pipeline/refdata-scripts/security_events_pit.py.
Drops in refdata/security_events_pit_v1.parquet.counts.json. Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'security_events_pit_v1'
assert N not in old
ds.append({
 "name": N, "publisher": "quantum-data", "owner": "quantum-data",
 "schema": {"symbol": "string", "cik": "string", "composite_figi": "string", "event": "string", "effective_date": "string",
            "new_symbol": "string", "source": "string", "source_id": "string", "basis": "string", "available_at": "timestamp_us_utc",
            "inputs_visible_at": "int64"},
 "key": ["symbol", "event", "effective_date", "source", "source_id"], "event_time_col": "effective_date",
 "stamping": {"asof_cadence": "minute", "avail_col": "available_at", "avail_unit": "us"},
 "frontier": {"kind": "schedule", "schedule": "manual: re-run after ticker_renames_pit_v1 / exchange_listing_notices_v2 / cik_ticker_monthend_pit_v1 rebuild"},
 "revisions": {"class": "immutable"}, "pit_from": "2003-09-01",
 "provenance": {"kind": "derived_asof", "inputs": ["ticker_renames_pit_v1", "exchange_listing_notices_v2", "cik_ticker_monthend_pit_v1"],
                "producer": "quantum-feed crates/qf-data/pipeline/refdata-scripts/security_events_pit.py. derived_asof (quantum-navigator 12-10 05:17Z): inputs are versions stores only; each row's inputs_visible_at = max(visible_at of its input rows) and available_at = max(theirs); the store's visible_at is inputs_visible_at and NEVER takes a floor from the capture. Gate tests/asof/test_security_events_cut.py: the rebuild from the inputs as visible at t equals the rows visible at t, at >= 20 cuts under both visible_at and available_at."},
 "planted_future": {"key": {"symbol": "__planted__", "event": "__planted__", "effective_date": "2099-01-01", "source": "__planted__", "source_id": "__planted__"}},
 "stores": [{"store": "longterm", "retention_days": None}], "modes": ["live", "replay"], "mode": "reference",
 "storage": {"format": "versions", "location": f"/mnt/db/quantum/qf-data/asof/{N}"}, "entity_col": "symbol"})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
