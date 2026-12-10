#!/usr/bin/env python3
"""pm:kalshi / pm:polymarket as-of entries over the bellwether corpus (quantum-data ASSIGN 12-10 f5ae1699; quantum-navigator 9e6c43ef/34aac4a5;
bellwether 756a6ea1/9dfb52e4; plan:P20). The corpus stays unpublished: each entry is a VERSIONS store (quantum-data builds, /mnt/db) fed from
the fleet-local bellwether paths, append-only, every row pinned at first ingest so a bellwether re-run or compaction never rewrites history.
markets: ONLY kind=walks_markets/walk=<ts>/ (one dir per catalogue walk, never swapped; 2026-09-05+; polymarket has no 2026-10-21 walks);
  available_at = snapshot_ts (recorder wall clock). kind=markets (partition replaced whole) is NOT a source.
settlements: polymarket available_at = snapshot_ts (first-seen, settlement.py); kalshi available_at = recv_ts (first-seen) for rows first
  captured live (settlement_ts >= 2026-11-18T21:52Z), else settlement_ts + 1 h (known_basis 'settlement_ts+1h'; backfill o-<SERIES>.parquet
  has no capture time and is replaced on re-run). Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
B = '/mnt/nas/data/bellwether'
MK = {"market_id": "string", "condition_id": "string", "question": "string", "outcome": "string", "slug": "string", "end_date_iso": "string",
      "close_ts": "int64", "active": "bool", "closed": "bool", "accepting_orders": "bool", "winner": "bool", "settlement_ts": "int64",
      "settlement_result": "string", "rule_hash": "string", "snapshot_ts": "int64", "state": "string", "content_hash": "string", "known_basis": "string", "available_at": "timestamp_us_utc"}
def e(n, schema, key, ent, ev, pit, prod, src):
    return {"name": n, "publisher": "massive", "owner": "massive", "schema": schema, "key": key, "event_time_col": ev,
            "stamping": {"asof_cadence": "minute", "avail_col": "available_at", "avail_unit": "us", "latest_per": [ent]},
            "frontier": {"kind": "schedule", "schedule": "versions build from bellwether every 6h (walks are written up to 4x/day)"},
            "revisions": {"class": "versioned", "from": pit}, "pit_from": pit,
            "provenance": {"kind": "fact", "producer": prod + f" Source (fleet-local, never published): {src}. Store built by quantum-data, append-only, rows pinned at first ingest."},
            "planted_future": {"key": {k: '__planted__' for k in key}},
            "stores": [{"store": "longterm", "retention_days": None}], "modes": ["live", "replay"], "mode": "reference",
            "storage": {"format": "versions", "location": f"/mnt/db/quantum/qf-data/asof/{n}"}, "entity_col": ent}
new = [e('pm_kalshi_markets_v1', MK, ['market_id', 'available_at'], 'market_id', 'available_at', '2026-09-05',
         "Kalshi market catalogue; available_at = snapshot_ts (bellwether recorder clock, ms), known_basis 'snapshot_ts'. CHANGE-ONLY VERSIONS (quantum-data ee760481, quantum-navigator 657e9314): a new version only when content_hash (all columns except snapshot_ts) changes, walks in snapshot_ts order; available_at = snapshot_ts of the first walk showing that state; state 'present' | 'absent' (tombstone only after absence from 2 consecutive COMPLETE walks, available_at = the second's snapshot_ts). Complete walk: walk=<id>/_COMPLETE.json where present, else rows >= 0.75 x max(rows of the prior 4 walks) (bellwether catalogue.py _publishable, a3ad18f). 'Unchanged vs not walked' at t: latest version <= t plus a complete walk in (version, t] from pm_<venue>_walks_v1 (quantum-data 196acf2d).",
         f"{B}/venue=kalshi/date=*/kind=walks_markets/walk=*/"),
       e('pm_polymarket_markets_v1', MK, ['market_id', 'available_at'], 'market_id', 'available_at', '2026-09-05',
         "Polymarket market catalogue; available_at = snapshot_ts. GAP: no walks for 2026-10-21 (no tombstones written for it). CHANGE-ONLY VERSIONS (quantum-data ee760481, quantum-navigator 657e9314): a new version only when content_hash (all columns except snapshot_ts) changes, walks in snapshot_ts order; available_at = snapshot_ts of the first walk showing that state; state 'present' | 'absent' (tombstone only after absence from 2 consecutive COMPLETE walks, available_at = the second's snapshot_ts). Complete walk: walk=<id>/_COMPLETE.json where present, else rows >= 0.75 x max(rows of the prior 4 walks) (bellwether catalogue.py _publishable, a3ad18f). 'Unchanged vs not walked' at t: latest version <= t plus a complete walk in (version, t] from pm_<venue>_walks_v1 (quantum-data 196acf2d).",
         f"{B}/venue=polymarket/date=*/kind=walks_markets/walk=*/"),
       e('pm_kalshi_settlements_v1', {"market_id": "string", "series": "string", "event_ticker": "string", "result": "string", "settlement_value": "float64",
          "settlement_ts": "int64", "close_ts": "int64", "open_ts": "int64", "status": "string", "market_type": "string", "recv_ts": "int64",
          "known_basis": "string", "available_at": "timestamp_us_utc"}, ['market_id'], 'market_id', 'settlement_ts', '2026-11-18',
         "Kalshi settled markets (2021-07+). available_at = recv_ts (first-seen, known_basis 'recv_ts') when settlement_ts >= 2026-11-18T21:52Z; else settlement_ts + 1 h (known_basis 'settlement_ts+1h': backfill rows have no capture time).",
         f"{B}/venue=kalshi/date=*/kind=settlements/"),
       e('pm_polymarket_settlements_v1', {"condition_id": "string", "oracle": "string", "question_id": "string", "block_number": "int64", "settled_ts": "int64",
          "tx_hash": "string", "outcome_slot_count": "int64", "payout_numerators": "string", "winning_outcome_index": "int64", "snapshot_ts": "int64",
          "known_basis": "string", "available_at": "timestamp_us_utc"}, ['condition_id'], 'condition_id', 'settled_ts', '2026-04-13',
         "Polymarket on-chain resolutions (CTF ConditionResolution); available_at = snapshot_ts (first-seen by settlement.py, known_basis 'snapshot_ts').",
         f"{B}/venue=polymarket/date=*/kind=settlements/")]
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
for v in ('kalshi', 'polymarket'):
    new.append({"name": f"pm_{v}_walks_v1", "publisher": "massive", "owner": "massive",
     "schema": {"walk_ts": "int64", "rows": "int64", "ref_rows": "int64", "complete": "bool", "complete_basis": "string", "available_at": "timestamp_us_utc"},
     "key": ["walk_ts"], "event_time_col": "available_at", "stamping": {"asof_cadence": "minute", "avail_col": "available_at", "avail_unit": "us"},
     "frontier": {"kind": "schedule", "schedule": "versions build from bellwether every 6h"}, "revisions": {"class": "immutable"}, "pit_from": "2026-09-05",
     "provenance": {"kind": "fact", "producer": f"One row per {v} catalogue walk (bellwether venue={v}/date=*/kind=walks_markets/walk=*/): walk_ts = the walk's snapshot_ts, rows, ref_rows = max(rows of the prior 4 walks), complete = _COMPLETE.json present (complete_basis 'marker') else rows >= 0.75 x ref_rows (complete_basis 'rows_rule'); available_at = walk_ts. A date with no walk has no row (polymarket 2026-10-21). Store built by quantum-data, append-only."},
     "planted_future": {"key": {"walk_ts": "__planted__"}},
     "stores": [{"store": "longterm", "retention_days": None}], "modes": ["live", "replay"], "mode": "reference",
     "storage": {"format": "versions", "location": f"/mnt/db/quantum/qf-data/asof/pm_{v}_walks_v1"}, "market_wide": True})
for x in new:
    assert x['name'] not in old; ds.append(x)
al['options:open_interest'] = {'dataset': 'options_oi_contract_daily_v1', 'col': 'open_interest', 'event_col': 'oi_session', 'ticker_col': 'contract'}
al['pm:kalshi'] = {'dataset': 'pm_kalshi_markets_v1', 'col': 'settlement_result', 'event_col': 'available_at', 'ticker_col': 'market_id'}
al['pm:kalshi:settlements'] = {'dataset': 'pm_kalshi_settlements_v1', 'col': 'result', 'event_col': 'settlement_ts', 'ticker_col': 'market_id'}
al['pm:polymarket'] = {'dataset': 'pm_polymarket_markets_v1', 'col': 'winner', 'event_col': 'available_at', 'ticker_col': 'market_id'}
al['pm:polymarket:settlements'] = {'dataset': 'pm_polymarket_settlements_v1', 'col': 'winning_outcome_index', 'event_col': 'settled_ts', 'ticker_col': 'condition_id'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
