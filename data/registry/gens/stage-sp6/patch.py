#!/usr/bin/env python3
"""Stage gen sp6 (12-07): sp500_membership_pit_v1 first_tradable (quantum-navigator 12-07, mcp_polygon@7d5f5a1); ticker_renames_pit_v1
stamping.stamp_trusted (quantum-data 12-07 ASK: known_at is effective 00:00 ET, late never early); short_interest_pit_v1 days_to_cover 999.99
sentinel -> null + days_to_cover_capped (quantum-navigator 12-07); as_known_from = pit_from on borrow/shortable lanes (p0hv); aliases calendar (navigator-9 bc565a8b) and mind:events (navigator-9 12-07).
Usage: QF_PIPELINE=<qf master pipeline> [BASE=<reg>] patch.py. Writes registry_v0.json + entries_to_sign.tsv here."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']
for d in ds:
    if d['name'] == 'sp500_membership_pit_v1':   # first_tradable split out to its own lane (quantum-reviewer f9a9b51 / 708c15be)
        SP5 = d
        d['provenance']['producer'] = d['provenance']['producer'].replace('(mcp_polygon@1ab15e3)', '(mcp_polygon@%s)' % os.environ['SP5_SHA']) + (
            ' Wikipedia share classes written without the dot are mapped to the dotted ticker live on that date. The first session with a bar for each add '
            'is published separately as sp500_first_tradable_v1 (visible at that session close); consumers buy on it, never on the add date.')
    if d['name'] == 'ticker_renames_pit_v1':
        d['stamping']['stamp_trusted'] = True
    if d['name'] == 'short_interest_pit_v1':
        d['schema']['days_to_cover_capped'] = 'bool'
        d['provenance']['producer'] = d['provenance']['producer'] + (
            ' days_to_cover: the vendor value 999.99 is a cap sentinel (651,314 of 3,984,289 rows, 2017-2026), served as null with days_to_cover_capped = true.')
import copy
ft = copy.deepcopy(SP5); [ft.pop(k, None) for k in ('storage', 'mode', 'as_known_from')]
ft.update(name='sp500_first_tradable_v1', key=['index', 'ticker', 'effective_date'], event_time_col='first_tradable',
          schema={'index': 'string', 'ticker': 'string', 'cik': 'string', 'event_time': 'date', 'effective_date': 'string', 'first_tradable': 'date', 'visible_at': 'timestamp_us_utc'},
          value_kind={'effective_date': 'date'})
ft['stamping'] = {'asof_cadence': 'minute', 'avail_col': 'visible_at', 'latest_per': ['index', 'ticker', 'effective_date']}
ft['planted_future'] = {'key': {'index': '__planted__', 'ticker': '__planted__', 'effective_date': '2099-01-01'}}
ft['provenance'] = {'kind': 'computed', 'producer': (
    'data/registry/builders/sp500_membership_pit.py (mcp_polygon@%s): one row per sp500_membership_pit_v1 add (member 1.0, basis not seed) with '
    'first_tradable = the first XNYS session >= the effective date with a stock_day_aggs_adj bar, visible_at = that session close (exchange_calendars XNYS; '
    '"a bar exists that day" is settled only at the close). Spin-offs are added when-issued and Massive has no when-issued bars: QEP, XYL, TRIP +1 session, '
    'PSX +6. The build fails if any add has no bar within 10 sessions; adds whose effective date is after the last bar are absent until the next build. '
    'Consumers buy on first_tradable, never on the add date; a book trading the effective-day open uses the membership row and handles a no-trade at run time.') % os.environ['SP5_SHA']}
ds.append(ft)
BORROW = {'iborrowdesk_daily_v1', 'ibkr_shortable_vintages', 'borrow_rule_v1', 'borrow_est_v0_daily', 'htb5_ok_txt',
          'international_data_borrow_est_v0_parquet', 'qd__borrow_daily_v1'}   # p0hv: borrow/shortable lanes with a pit_from (borrow_proxy_daily_v1/v2 have none)
for d in ds:
    if d['name'] in BORROW and d.get('pit_from'): d['as_known_from'] = d['pit_from'].replace('-', '')
# value_kind date on string-stored dates of stored datasets (navigator-8 2600f62c; kinds on master b407c6d13 from quantum-feed@375f6cc18)
for d in ds:
    if 'storage' not in d: continue
    for k, t in d['schema'].items():
        if t == 'string' and (k == 'date' or k.endswith('_date')):
            d.setdefault('value_kind', {})[k] = 'date'
for d in ds:
    if d['name'] == 'sec_filing_events_v2':   # quantum-feed@821a9732f on master b407c6d13; store rebuilt by quantum-data qd-secfe-stable-1207b
        d['event_time_stable'] = {'fallback_col': 'available_at_filed_2359'}
# month-end lanes (navigator-8 12-07): CS fill, CIK gate + recovery with cik_basis, entity ticker, value_kind integer on cik; NEW security_type lane
ME_PROV = (' CS names with a bar in the snap month but absent from the snap are filled from the nearest EARLIER active snap with the same cik and type, '
    'stamped as the filled snap (available_basis filled_earlier_snap; 166 rows 2009-2025; builders/monthend_fill.py). CIK gate: the vendor back-dates '
    "today's cik (DIS 2003 shows 0001744489, first EDGAR filing 2018-06-25); a cik on a snap before that CIK's first EDGAR filing is nulled "
    '(10,869 rows, 357 tickers; gens/stage-tsm/snap_before_first_edgar.tsv; pre-EDGAR CIKs left), then recovered from EDGAR names '
    '(builders/cik_recover.py: the matched name covers the snap date and the CIK first filed on or before it, build fails otherwise; 5,136 '
    'recovered). cik_basis vendor | unique | dominant (one candidate with >= 5x the filings of the next) | null. Still null: mostly ADRs, ETFs, ETNs '
    'and tracking stocks; operating companies among them include WRK 2015, CCE 2010, RRD 2005, PSUN 2005, LINTA 2011, CAB 2014, AMMD 2006, MIC 2013. '
    'Active rows before the first bar: gens/stage-tsm/active_before_first_bar.tsv.')
for d in ds:
    if d['name'] == 'cik_ticker_monthend_pit_v1':
        d['schema'] = {'snap': 'date', 'ticker': 'string', 'cik': 'string', 'cik_basis': 'string', 'composite_figi': 'string', 'active': 'bool',
                       'available_at': 'timestamp_ns_utc', 'available_basis': 'string'}
        d['provenance']['producer'] = d['provenance']['producer'].replace('available_basis: modelled_snap+1d | fetched.', 'available_basis: modelled_snap+1d | fetched | filled_earlier_snap.') + ME_PROV
        d['entity_col'] = 'ticker'; d['value_kind'] = {'cik': 'integer'}
ds.append({'name': 'security_type_monthend_pit_v1', 'publisher': 'massive', 'owner': 'massive',
    'schema': {'snap': 'date', 'ticker': 'string', 'type': 'string', 'cik': 'string', 'cik_basis': 'string', 'active': 'bool',
               'available_at': 'timestamp_ns_utc', 'available_basis': 'string'},
    'key': ['snap', 'ticker'], 'event_time_col': 'snap', 'stamping': {'asof_cadence': 'minute', 'avail_col': 'available_at'},
    'frontier': {'kind': 'schedule'}, 'revisions': {'class': 'immutable'}, 'pit_from': '2003-10-01',
    'provenance': {'kind': 'computed', 'producer': 'data/registry/builders/security_type_monthend_pit.py from ticker_snapshots_monthend (Massive '
        '/v3/reference/tickers?date=<snap>, active true+false): the security type (CS, ETF, ADRC, PFD, WARRANT, ...) of every ticker at each month-end, '
        'visible at snap+1d 00:00 ET (modelled) or the fetch time. Tickers with a stock_day_aggs_adj bar in the snap month but no snap row are served '
        "as type 'unknown' (available_basis bar_no_snap, quantum-navigator 90d96b03)." + ME_PROV},
    'planted_future': {'key': {'snap': '2099-01-01', 'ticker': '__planted__'}},
    'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live', 'replay'],
    'entity_col': 'ticker', 'value_kind': {'type': 'code', 'cik': 'integer'}})
al = dict(live.get('aliases') or {})
al['calendar'] = {'dataset': 'us_equity_rth_sessions_v1', 'col': 'open_ns,close_ns'}
al['mind:events'] = {'dataset': 'mind_events_v1', 'col': 'subject,payload'}
ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
