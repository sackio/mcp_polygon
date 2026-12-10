#!/usr/bin/env python3
"""options_oi_contract_daily_v1: per-contract open interest snapshots (2026-11-10+), split out of stage-pm (no store build needed: file store over
/mnt/overflow/massive/options_oi_snapshot/YYYY/YYYY-MM-DD.parquet). Alias options:open_interest. Evolver need 1 (thread-quantum-navigator-1 6f7716cd), plan:P20.
Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
new = []
new.append({"name": "options_oi_contract_daily_v1", "publisher": "massive", "owner": "massive",
 "schema": {"contract": "string", "underlying": "string", "expiration": "string", "strike": "float64", "type": "string", "open_interest": "int64",
            "implied_volatility": "float64", "delta": "float64", "gamma": "float64", "theta": "float64", "vega": "float64", "underlying_price": "float64",
            "day_volume": "int64", "captured_at": "timestamp_ns_utc", "oi_session": "string", "dv_rank": "float64"},
 "key": ["contract", "oi_session"], "event_time_col": "oi_session",
 "stamping": {"asof_cadence": "minute", "avail_col": "captured_at", "latest_per": ["contract"]},
 "frontier": {"kind": "schedule", "schedule": "k8s CronJob massive/massive-options-oi-snapshot, weekdays 08:00 ET"}, "revisions": {"class": "immutable"},
 "pit_from": "2026-11-10",
 "provenance": {"kind": "fact", "producer": "builders/options_oi_snapshot.py: Massive REST /v3/snapshot/options/{underlying} (paged) for the PIT top-500 underlyings by trailing-60d median dollar volume, one file per capture day. KEY BY oi_session: open_interest captured 08:00 ET on D is OCC OI as of the close of session D-1. implied_volatility/greeks/day_* are Massive's last-computed values at capture, not a session close. A chain whose capture failed is absent (unknown, never zero). evolver need options:open_interest (thread-quantum-navigator-1 6f7716cd)."},
 "planted_future": {"key": {"contract": "__planted__", "oi_session": "2099-01-01"}, "payload": {"open_interest": 1}},
 "stores": [{"store": "longterm", "retention_days": None}], "modes": ["live", "replay"], "mode": "reference",
 "storage": {"format": "file", "location": "/mnt/overflow/massive/options_oi_snapshot/YYYY", "glob": "*.parquet"}, "entity_col": "contract"})
for x in new:
    assert x['name'] not in old; ds.append(x)
al['options:open_interest'] = {'dataset': 'options_oi_contract_daily_v1', 'col': 'open_interest', 'event_col': 'oi_session', 'ticker_col': 'contract'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
