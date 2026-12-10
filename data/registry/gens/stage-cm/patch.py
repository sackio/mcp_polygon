#!/usr/bin/env python3
"""(1) cik_ticker_monthend_pit_v1 + security_type_monthend_pit_v1: snap 2010-03-31 vendor hole repaired (quantum-data 12-10 c58214ff, plan:P20).
The vendor's /v3/reference/tickers?date=2010-03-31 omits 303 tickers (MSFT, NVDA, ...; re-pulled 12-10, same 15,020 rows) that its 2010-03-30
listing carries. refdata/ticker_snapshots_monthend_supp.parquet holds those prior-day rows; builders/monthend_fill.load_snaps adds them to that snap
only for tickers absent from it, stamped like the snap (modelled snap+1d), available_basis 'prior_day_listing'.
(2) NEW coin_mcap_daily_pit_v1, btc_dominance_daily_pit_v1, btc_hashrate_daily_pit_v1 (evolver needs asof:CRYPTO:market_cap / onchain,
thread-quantum-navigator-1 6f7716cd): Coin Metrics community pulls of 2026-10-10/11 restamped available_at = D+1 06:00Z (modelled);
builders/coinmetrics_pit_v1.py. Values are the vendor's 2026-10 view of history (revisable). Frontier: none (one-shot pull, ends 2026-10-10).
Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for d in ds:
    if d['name'] in ('cik_ticker_monthend_pit_v1', 'security_type_monthend_pit_v1'):
        assert 'prior_day_listing' not in d['provenance']['producer']
        d['provenance']['producer'] += " available_basis 'prior_day_listing': snap 2010-03-31 vendor hole (303 tickers absent from the vendor's 03-31 listing) filled from its 2010-03-30 listing (refdata/ticker_snapshots_monthend_supp.parquet), stamped like the snap."
RL = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
PROD = ("builders/coinmetrics_pit_v1.py: Coin Metrics community API pull of 2026-10-10/11 (no refresh), available_at MODELLED = date + 1 day 06:00 UTC "
        "(available_basis 'modelled_d+1_06Z'; a UTC-day value is complete after D+1 00:00Z). Values are the vendor's 2026-10 view of history, not "
        "first-published values (Coin Metrics restates supply and hash rate).")
def entry(n, schema, key, ent, payload, extra=''):
    return {"name": n, "publisher": "massive", "owner": "massive", "schema": schema, "key": key, "event_time_col": "date",
            "stamping": {"asof_cadence": "minute", "avail_col": "available_at", **({"latest_per": [ent]} if ent else {})},
            "frontier": {"kind": "schedule", "schedule": "none: one-shot pull ending 2026-10-10"}, "revisions": {"class": "revisable"},
            "pit_from": None, "provenance": {"kind": "fact", "producer": PROD + extra},
            "planted_future": {"key": {k: ('2099-01-01' if k == 'date' else '__planted__') for k in key}, "payload": payload},
            "stores": [{"store": "longterm", "retention_days": None}], "modes": ["live", "replay"], "mode": "reference",
            "storage": {"format": "file", "location": RL, "glob": n + ".parquet"}, **({"entity_col": ent} if ent else {"market_wide": True})}
new = [entry('coin_mcap_daily_pit_v1', {"date": "string", "asset": "string", "mcap_usd": "float64", "available_at": "timestamp_ns_utc", "available_basis": "string"},
             ['date', 'asset'], 'asset', {"mcap_usd": 1.0}, " 135 assets (Coin Metrics asset ids, lower case: btc, eth, ...); CM computed price x supply, coverage varies by asset."),
       entry('btc_dominance_daily_pit_v1', {"date": "string", "btc_mcap": "float64", "total_mcap_n_assets": "float64", "n_assets": "int64", "stable_mcap": "float64",
             "dom_incl_stables": "float64", "dom_excl_stables": "float64", "available_at": "timestamp_ns_utc", "available_basis": "string"},
             ['date'], None, {"btc_mcap": 1.0}, " TRAP: total = only Coin Metrics' covered assets (2 in 2013, 20 in 2017, 85 in 2020, 104 in 2026), so dominance is biased high early and vs the all-coin figure."),
       entry('btc_hashrate_daily_pit_v1', {"date": "string", "hashrate_cm_ths": "float64", "hashrate_bc_ths": "float64", "available_at": "timestamp_ns_utc", "available_basis": "string"},
             ['date'], None, {"hashrate_cm_ths": 1.0}, " hashrate_bc_ths = blockchain.com; both are estimates from block count x difficulty (raw daily, noisy).")]
for e in new:
    assert e['name'] not in old; ds.append(e)
al['asof:CRYPTO:market_cap'] = {'dataset': 'coin_mcap_daily_pit_v1', 'col': 'mcap_usd', 'event_col': 'date', 'ticker_col': 'asset'}
al['asof:CRYPTO:btc_dominance'] = {'dataset': 'btc_dominance_daily_pit_v1', 'col': 'dom_excl_stables', 'event_col': 'date', 'ticker_col': None}
al['asof:CRYPTO:total_mcap'] = {'dataset': 'btc_dominance_daily_pit_v1', 'col': 'total_mcap_n_assets', 'event_col': 'date', 'ticker_col': None}
al['asof:CRYPTO:onchain:hashrate'] = {'dataset': 'btc_hashrate_daily_pit_v1', 'col': 'hashrate_cm_ths', 'event_col': 'date', 'ticker_col': None}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
