#!/usr/bin/env python3
"""stage-reg3: register 8 held catalog-only sources (quantum-data 493a7a69 batch 2; massive/p0oh). Key uniqueness measured 12-11 (rows == distinct key):
  fx_daily_all                 key (pair, date)                  event date        avail available_at (INFERRED date+1d 12:00Z)   daily   from 2009-09-25
  crypto_perp_funding_history_v2 key (exchange, base, fundingTime) event fundingTime avail available_at_safe (INFERRED +~5 min)    hourly  from 2020-01-01
  tsa_checkpoint_daily         key (date, captured_at), latest_per [date]  event date avail available_at (INFERRED next wkday 12:00 ET) daily from 2019-01-01
  eia_weekly_consensus         key (series, weekEnding)          event weekEnding  avail available_at, null (2,323 actual-only rows) -> releaseAt  daily from 2012-01-06
  russell_recon_changes        key (listDate, stage, index, ticker, change) event listDate avail available_at = min(publishedAt ASSUMED 18:00 ET, wayback) daily from 2016-06-17
  google_trends_pit            key (key, run_date, date)         event date        avail available_at = run capture   daily  from 2026-07-26 (no row visible before 10-26 capture)
  political_polls_v1           key (key)                         event endDate     avail available_at, null (472) -> first_seen_at  daily  from 2023-04-25
  shiller_sp500_monthly        key (month)                       event month       avail available_at (INFERRED month end+~30d)  daily  from 1871-01-01;
                               unsafe_fields fwd10y_* (look-ahead by construction) nulled on every row (before 9999-12-31)
All revisions class revisable (latest vintage only; Shiller, TSA, polls backfills are current values, not a PIT record: residual in traps).
Deferred to a later stage (need an avail rule or schema): vx_futures_daily_v2, ff5_mom_daily_v2, sec_13f_holdings_2001_2013_v1, opra_quotes_sampled_v1,
fx_marks_v1, borrow_est_pit_v1; bellwether_* with stage-pm. Rules mirrored in meta.json (catalog). Patched onto the live gen. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); sys.path.insert(0, R)
import registry_v0 as RV
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); cat = {d['name']: d for d in json.load(open(f'{R}/catalog.json'))['datasets']}
D, H = 'daily', 'hourly'
OV = {
 'fx_daily_all': (['pair', 'date'], 'date', '2009-09-25', {'asof_cadence': D, 'avail_col': 'available_at'}),
 'crypto_perp_funding_history_v2': (['exchange', 'base', 'fundingTime'], 'fundingTime', '2020-01-01', {'asof_cadence': H, 'avail_col': 'available_at_safe'}),
 'tsa_checkpoint_daily': (['date', 'captured_at'], 'date', '2019-01-01', {'asof_cadence': D, 'avail_col': 'available_at', 'latest_per': ['date']}),
 'eia_weekly_consensus': (['series', 'weekEnding'], 'weekEnding', '2012-01-06', {'asof_cadence': D, 'avail_col': 'available_at', 'avail_fallback': {'col': 'releaseAt'}}),
 'russell_recon_changes': (['listDate', 'stage', 'index', 'ticker', 'change'], 'listDate', '2016-06-17', {'asof_cadence': D, 'avail_col': 'available_at'}),
 'google_trends_pit': (['key', 'run_date', 'date'], 'date', '2026-07-26', {'asof_cadence': D, 'avail_col': 'available_at'}),
 'political_polls_v1': (['key'], 'endDate', '2023-04-25', {'asof_cadence': D, 'avail_col': 'available_at', 'avail_fallback': {'col': 'first_seen_at'}}),
 'shiller_sp500_monthly': (['month'], 'month', '1871-01-01', {'asof_cadence': D, 'avail_col': 'available_at',
     'unsafe_fields': {'fields': ['fwd10y_ann_real_stock_return', 'fwd10y_ann_real_bond_return', 'fwd10y_real_excess_ann'], 'before': '9999-12-31',
                       'note': 'forward 10y returns: look-ahead by construction (stage-reg3)'}}),
}
for n, (key, et, pf, st) in OV.items():
    assert n not in old, n
    c = cat[n]; e = RV.from_catalog(c)
    for k in key + [et] + [st['avail_col']] + ([st['avail_fallback']['col']] if 'avail_fallback' in st else []):
        assert k in e['schema'], (n, k)
    e.update(key=key, event_time_col=et, pit_from=pf, stamping=st, revisions={'class': 'revisable'}, modes=['live', 'replay'], mode='reference',
             market_wide=True, stores=[{'store': 'longterm', 'retention_days': None}],
             storage={'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{n}'},
             provenance={'kind': 'fact', 'producer': (str(c.get('builder') or c.get('source') or '') + ' | ' + str(c.get('traps') or ''))[:600]},
             source={'endpoint': None, 'lane': None, 'class': 'third_party'},
             planted_future={'key': {k: RV._sentinel(e['schema'].get(k), k, et) for k in key}})
    MWR = {'russell_recon_changes': 'a reconstitution add/delete list is read whole per stage; ticker is part of the row identity, not a per-entity series',
           'google_trends_pit': 'one row per search term (key) and run; ticker is a tag on the term, many terms are not tickers'}
    if any(c in e['schema'] for c in ('ticker', 'tickers', 'symbol', 'cik')) or 'id' in key:
        e['market_wide_reason'] = MWR[n]
    ds.append(e)
ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
