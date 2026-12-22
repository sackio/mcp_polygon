#!/usr/bin/env python3
"""stage-eor (from stage-sel): four derived_asof stores, the levinv_map_pit_v1 contract (versions store; key = the reader's key + available_at,
latest_per = the reader's key). Builders mcp_polygon@64765a5: builders/selection_ranks_v1.py (dollar_volume_rank_pit_v1,
earnings_overnight_rank_pit_v1, options_oi_rank_pit_v1; universe selection as data, Ben accepted a0ct #quantum-navigator 12-21
22:48 ET) and builders/nyse_mcap_breakpoints_pit_v1.py (quantum-data/p1ph). quantum-data ASSIGN 2026-12-22 be0a975d, 2ee7451b, 890fead7. plan:P20"""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
tmpl = {d['name']: d for d in ds}['levinv_map_pit_v1']
U, TS, F, I, S = 'timestamp_ns_utc', 'timestamp[us]', 'float64', 'int64', 'string'
SEL = 'data/registry/builders/selection_ranks_v1.py (mcp_polygon@dd18840)'
FRONT = 'on rebuild by quantum-data ({b}); no timed refresh yet'
NEW = [
 dict(name='dollar_volume_rank_pit_v1', pit_from='2024-01-02', event_time_col='date', latest=['date', 'type', 'rank'],
      schema={'date': TS, 'type': S, 'rank': I, 'ticker': S, 'dollar_volume': F, 'available_at': U, 'inputs_visible_at': I},
      inputs=['stock_day_aggs_unadj_pit_v1', 'ticker_snapshots_monthend'], builder=SEL, producer=(
      SEL + ': per (date, type) the tickers ranked 1..1000 by dollar_volume = c * v of the unadjusted day bar (the FIRST version '
      'of each (ticker, date) in stock_day_aggs_unadj_pit_v1; later revisions are not re-ranked), ties by ticker; type = the vendor '
      'reference type in the newest month-end listing snapshot (ticker_snapshots_monthend; availability modelled snap+1d 00:00 ET '
      'when fetched_at is NaT, the cik_ticker_monthend_pit_v1 rule) available when the ranking is. available_at = the latest '
      'visible_at of that date\'s bars. Read for D: keys {"type":[...]}, as_of D open - 1 ns, lookback_days 7; newest date.')),
 dict(name='earnings_overnight_rank_pit_v1', pit_from='2024-01-03', event_time_col='date', latest=['date', 'ticker'],
      schema={'date': TS, 'ticker': S, 'report_date': TS, 'session': S, 'time': S, 'prev_session': TS, 'dollar_volume': F,
              'rank': 'int32', 'available_at': U, 'inputs_visible_at': I},
      inputs=['earnings_calendar_pit_v1', 'stock_day_aggs_unadj_pit_v1'], builder=SEL, producer=(
      SEL + ': session D lists the tickers releasing between the prior session close and D open (report_date = prior session and '
      'session amc, or report_date = D and session bmo), from earnings_calendar_pit_v1 as visible at D 09:30 ET - 1 ns (per ticker '
      'the newest row with report_date within 10 days of D); rank by prior-session dollar_volume (null if that bar was not visible '
      'by then). available_at = inputs_visible_at = D 09:30 America/New_York - 1 ns: every input is cut at that time, and membership and rank depend on all of them (quantum-reviewer fd2fe1c).')),
 dict(name='options_oi_rank_pit_v1', pit_from='2026-11-09', event_time_col='available_at',
      latest=['underlying', 'expiration', 'oi_session', 'rank'],
      schema={'underlying': S, 'expiration': S, 'oi_session': S, 'rank': I, 'contract': S, 'strike': F, 'type': S,
              'open_interest': I, 'delta': F, 'available_at': U, 'inputs_visible_at': I},
      inputs=['options_oi_contract_daily_v1'], builder=SEL, producer=(
      SEL + ': per (underlying, expiration, oi_session) every contract ranked 1..n by open_interest (no cap; delta, strike and type carried with it) (the first version of each '
      '(contract, oi_session) in options_oi_contract_daily_v1), ties by contract; available_at = the latest available_at of that '
      'group\'s rows. Read: keys {"underlying":[...],"expiration":[...]}.')),
 dict(name='nyse_mcap_breakpoints_pit_v1', pit_from='2010-01-31', event_time_col='month_end', latest=['month_end'],
      schema={'month_end': TS, 'session': 'timestamp[ns]', 'n_firms': I, 'available_at': U, 'inputs_visible_at': U,
              **{f'p{q}': F for q in range(10, 100, 10)}},
      inputs=['ticker_snapshots_monthend', 'mcap_daily_pit_v1'], builder='data/registry/builders/nyse_mcap_breakpoints_pit_v1.py (mcp_polygon@64765a5)',
      producer=('data/registry/builders/nyse_mcap_breakpoints_pit_v1.py (mcp_polygon@64765a5): members of month M = the month-end '
      'listing snapshot (ticker_snapshots_monthend, snap = M\'s last day) rows with primary_exchange XNYS and type CS, one member '
      'per ticker (share classes separate, no company merge); market cap from mcap_daily_pit_v1 (first version of each (ticker, '
      'date)) on the last session on or before the snap; p10..p90 USD by linear interpolation. available_at = inputs_visible_at = '
      'max(the snap\'s available_at, the newest visible_at of the mcap rows used).')),
]
# stage-eor: the eor entry held from stage-sel (quantum-reviewer REFUSED fd2fe1c). Builder fixed at mcp_polygon@dd18840:
# inputs_visible_at = available_at (D 09:30 ET - 1 ns) on all 51,338 rows. On live 5c2ddd33f80b.
NEW = [n for n in NEW if n['name'] == 'earnings_overnight_rank_pit_v1']
for n in NEW:
    assert n['name'] not in old and set(n['inputs']) <= set(old), n['name']
    s = copy.deepcopy(tmpl)
    s.update(name=n['name'], owner='quantum-data', schema=n['schema'], key=n['latest'] + ['available_at'],
             event_time_col=n['event_time_col'], stamping={'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': n['latest']},
             frontier={'kind': 'schedule', 'schedule': FRONT.format(b=n['builder'].split(' ')[0])},
             revisions={'class': 'versioned', 'from': n['pit_from']}, pit_from=n['pit_from'],
             provenance={'kind': 'derived_asof', 'inputs': n['inputs'], 'producer': n['producer']},
             planted_future={'key': {**{k: '__planted__' for k in n['latest'] if n['schema'][k] == S},
                                     **{k: '2099-01-01T00:00:00Z' for k in n['latest'] if n['schema'][k] != S and k != 'rank'},
                                     **({'rank': 0} if 'rank' in n['latest'] else {}), 'available_at': '2099-01-01T00:00:00Z'}},
             storage={'format': 'versions', 'location': f"/mnt/db/quantum/qf-data/asof/{n['name']}"},
             )
    s.pop('entity_col', None); s.pop('market_wide', None)
    ENT = {'earnings_overnight_rank_pit_v1': 'ticker', 'options_oi_rank_pit_v1': 'underlying'}   # ranked lists per date: market-wide
    if n['name'] in ENT: s['entity_col'] = ENT[n['name']]
    else: s['market_wide'] = True; s['market_wide_reason'] = 'one ranked list (or one breakpoint row) per date for the whole market; the reader filters by its key columns'
    ds.append(s)
ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
