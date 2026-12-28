"""pit_ticker of DELISTING rows in exchange_listing_notices_v2 = the ticker(s) of the security the notice names (notice_symbol.resolve), ';'-joined,
'' when it names none or none matches; other event types untouched. quantum-data's rule (12-28), on the refdata files the daily job can read.
Candidates are point in time: tickers of the notice's cik in a month-end snapshot of the last 120 days, visible at the notice (16:00 ET on the
next session after filedDate, the registry rule), active in one of them or delisted at most 45 days before the filing.
Security NAMES come from ticker_snapshots_monthend, captured by 2026-11-02 for month-ends through 2026-10-31 and at
their fetched_at after that, so a name can be later than the notice."""
import collections, re, duckdb, numpy as np, pandas as pd
from notice_symbol import resolve

# '... no par value (See Exhibit A): Fund One; Fund Two' / '... of the following portfolios:; Fund One': the named funds decide, not the lead-in
LEAD = re.compile(r'^.*?(?:(?:exhibit|schedule|annex|appendix|attachment)\s+\w+\)?|following\s+\w+):[\s;]+(?=\S)', re.I | re.S)

def notice_visible(filed, D):
    s = pd.read_parquet(D + 'us_equity_rth_sessions_v2.parquet')
    s['d'] = s.date.astype(str).str[:10]
    days = np.array(sorted(set(s.d[s.session_type.isin(['FULL', 'HALF_DAY'])]) - set(s.d[s.session_type.eq('CLOSED')])))
    f = filed.astype(str).str[:10].to_numpy(dtype=str); i = np.searchsorted(days, f, side='right')
    if (i >= len(days)).any(): raise SystemExit('session list ends before a filing')
    return pd.to_datetime(days[i] + np.full(len(i), ' 16:00')).tz_localize('America/New_York').tz_convert('UTC').as_unit('ns').asi8

def apply(e, D):
    d = e.eventType.eq('delisting')
    x = e.loc[d, ['row_key', 'cik', 'filedDate', 'securityClass']].copy()
    x['cik'] = pd.to_numeric(x.cik, errors='coerce').map(lambda v: f'{int(v):010d}' if v == v else None)
    x['v'] = notice_visible(x.filedDate, D)
    c = duckdb.connect(); c.execute("set threads=1; set memory_limit='1500MB'"); c.register('n', x)
    q = c.execute(f"""with m as (select cast(snap as varchar)[:10] snap, ticker, cik, vendor_type ty, active, cast(delisted_utc as date) dl, epoch_ns(available_at) v
          from '{D}cik_ticker_monthend_pit_v1.parquet' where cik in (select distinct cik from n)),
        s as (select cast(snap as varchar)[:10] snap, ticker, name from '{D}ticker_snapshots_monthend.parquet' where ticker in (select ticker from m)),
        mm as (select m.*, s.name from m left join s using (snap, ticker))
        select n.row_key, mm.ticker, arg_max(mm.name, mm.snap) filter (where mm.name is not null), arg_max(mm.ty, mm.snap), max(mm.snap)
        from n join mm on n.cik = mm.cik and mm.v <= n.v and mm.snap::date >= n.filedDate::date - interval 120 day group by 1, 2
        having bool_or(coalesce(mm.active, true) or mm.dl >= n.filedDate::date - interval 45 day)""").fetchall()
    C = collections.defaultdict(dict)
    for k, t, nm, ty, ls in q: C[k][t] = (nm or '', ty, ls)
    r = [resolve(LEAD.sub('', s) if isinstance(s, str) else s, C.get(k, {})) for k, s in zip(x.row_key, x.securityClass)]
    e = e.copy()
    e.loc[d, 'pit_ticker'] = [';'.join(t) for t, _ in r]
    e.loc[d, 'pit_ticker_source'] = ['security_named' if t else '' for t, _ in r]
    print('delisting by named security', collections.Counter(h for _, h in r).most_common(8))
    return e
