#!/usr/bin/env python3
"""financials_asfiled_v1: as-of twin of financials_bulk_v1 built from SEC as-filed XBRL facts (sec_fsds_pit), same columns.
Why (massive 11-18, quantum-navigator T2): financials_bulk_v1 quarterly diluted EPS differs from the first-filed SEC value in
21.9% of 120k matched quarters (30% 2010-14, ~21% 2019-23, 4% 2026): its values are later/derived numbers, not what a
book could read at filing time.
One row per (cik, period_end, timeframe, adsh): every filing that reports a period (the original and any later filing that
re-reports it as a comparative or amendment) is its own row, available_at = that filing's acceptance time (ET, naive in
fsds -> localized ET). As-of readers take the newest row per (cik, period_end, timeframe) with available_at <= t.
timeframe: flows qtrs=1 -> quarterly, qtrs=4 -> annual; balance-sheet items (qtrs=0) attach to both at ddate. Cash-flow
items exist only where filed for qtrs 1/4 (10-Q Q2/Q3 cash flows are year-to-date and are left null).
ticker: the cik's ticker in the newest month-end listing (ticker_snapshots_monthend) at or before the filing date, else the
newest daily cik_ticker_snapshot before it: what a book saw then, not today's symbol.
period_end = financials_bulk_v1's fiscal date when one is within 10 days (FSDS rounds to month end; period_end_fsds keeps it).
ebitda = operating_income + DepreciationDepletionAndAmortization (null if either is missing). Built one filing year at a time."""
import os, sys, pandas as pd, numpy as np
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
OUT = R + 'financials_asfiled_v1.parquet'
FLOW = {'revenue': ['Revenues', 'RevenueFromContractWithCustomerExcludingAssessedTax', 'SalesRevenueNet'],
        'operating_income': ['OperatingIncomeLoss'], 'consolidated_net_income_loss': ['ProfitLoss', 'NetIncomeLoss'],
        'net_income_loss_attributable_common_shareholders': ['NetIncomeLoss'],
        'basic_earnings_per_share': ['EarningsPerShareBasic'], 'diluted_earnings_per_share': ['EarningsPerShareDiluted'],
        'basic_shares_outstanding': ['WeightedAverageNumberOfSharesOutstandingBasic'],
        'diluted_shares_outstanding': ['WeightedAverageNumberOfDilutedSharesOutstanding'],
        '_da': ['DepreciationDepletionAndAmortization'],
        'net_cash_from_operating_activities': ['NetCashProvidedByUsedInOperatingActivities'], 'dividends': ['PaymentsOfDividends']}
BS = {'total_assets': ['Assets'], 'total_liabilities': ['Liabilities'],
      'total_equity': ['StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest', 'StockholdersEquity'],
      'total_equity_attributable_to_parent': ['StockholdersEquity'], 'total_current_assets': ['AssetsCurrent'],
      'total_current_liabilities': ['LiabilitiesCurrent'], 'cash_and_equivalents': ['CashAndCashEquivalentsAtCarryingValue']}
TAGS = sorted({t for v in list(FLOW.values()) + list(BS.values()) for t in v})


def pick(g, m):
    out = {}
    for col, tags in m.items():
        s = None
        for t in tags:
            if t in g.columns: s = g[t] if s is None else s.fillna(g[t])
        out[col] = s if s is not None else np.nan
    return pd.DataFrame(out, index=g.index)


# cik -> ticker as listed at the time
me = pd.read_parquet(R + 'ticker_snapshots_monthend.parquet', columns=['snap', 'cik', 'ticker', 'active_flag']).dropna(subset=['cik'])
me = me[me.active_flag != False].sort_values(['snap', 'ticker']).drop_duplicates(['snap', 'cik'])[['snap', 'cik', 'ticker']]
sd = R + 'cik_ticker_snapshots/'
dl = [pd.read_parquet(sd + f, columns=['cik', 'ticker']).assign(snap=f[:10]) for f in sorted(os.listdir(sd)) if f.endswith('.parquet')]
lst = pd.concat([me] + [x.drop_duplicates('cik') for x in dl], ignore_index=True)
lst['snap_ts'] = pd.to_datetime(lst.snap); lst = lst.sort_values('snap_ts')
parts = []
for y in range(2009, 2027):
    f = pd.read_parquet(R + 'sec_fsds_pit.parquet', columns=['adsh', 'tag', 'ddate', 'qtrs', 'uom', 'value', 'cik', 'form', 'fy', 'fp', 'period', 'filed', 'accepted'],
                        filters=[('tag', 'in', TAGS), ('qtrs', 'in', [0, 1, 4]), ('filed', '>=', pd.Timestamp(f'{y}-01-01')), ('filed', '<', pd.Timestamp(f'{y+1}-01-01'))])
    if f.empty: continue
    f = f.drop_duplicates(['adsh', 'tag', 'ddate', 'qtrs'])
    meta = f.drop_duplicates('adsh').set_index('adsh')[['cik', 'form', 'fy', 'fp', 'period', 'filed', 'accepted']]
    w = f.pivot_table(index=['adsh', 'ddate', 'qtrs'], columns='tag', values='value', aggfunc='first')
    fl = w[w.index.get_level_values('qtrs') > 0]; bs = w[w.index.get_level_values('qtrs') == 0]
    a = pick(fl, FLOW).reset_index(); b = pick(bs, BS).reset_index().drop(columns='qtrs')
    rows = []
    for q, tf in ((1, 'quarterly'), (4, 'annual')):
        x = a[a.qtrs == q].drop(columns='qtrs').merge(b, on=['adsh', 'ddate'], how='left'); x['timeframe'] = tf; rows.append(x)
    x = pd.concat(rows, ignore_index=True).join(meta, on='adsh')
    x['ebitda'] = x.operating_income + x.pop('_da')
    parts.append(x); print(y, len(x), flush=True)
d = pd.concat(parts, ignore_index=True)
# FSDS rounds ddate to the month end (2025-06-30); financials_bulk_v1 keys on the fiscal date (2025-06-28). Take bulk's period_end
# for the same cik/timeframe within 10 days, so as-of reads key-match the source; unmatched rows keep the FSDS date.
bk = pd.read_parquet(R + 'financials_bulk_v1.parquet', columns=['cik', 'timeframe', 'period_end']).drop_duplicates()
bk['cik'] = bk.cik.astype(str).str.zfill(10); bk['pe_ts'] = pd.to_datetime(bk.period_end)
d['cik'] = d.cik.astype(str).str.zfill(10)
d = d.sort_values('ddate'); bk = bk.sort_values('pe_ts')
d = pd.merge_asof(d, bk[['cik', 'timeframe', 'pe_ts', 'period_end']], left_on='ddate', right_on='pe_ts', by=['cik', 'timeframe'],
                  direction='nearest', tolerance=pd.Timedelta(days=10)).drop(columns='pe_ts')
d['period_end_fsds'] = d.ddate.dt.strftime('%Y-%m-%d'); d['period_end'] = d.period_end.fillna(d.period_end_fsds)
same = d.ddate == d.period                                    # the filing's own period: fy/fp describe it
d['fiscal_year'] = d.fy.where(same); d['fiscal_quarter'] = d.fp.where(same)
d['filing_date'] = d.filed.dt.strftime('%Y-%m-%d'); d['filing_date_bs'] = d.filing_date; d['filing_date_cf'] = d.filing_date
d['available_at'] = d.accepted.dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC')
d['is_first_report'] = d.groupby(['cik', 'period_end', 'timeframe']).accepted.transform('min') == d.accepted
# financials_bulk_v1_pit drop-in columns: first filing date of the period, its lag from period end, matched flag
d['pit_filing_date'] = d.groupby(['cik', 'period_end', 'timeframe']).filed.transform('min').dt.strftime('%Y-%m-%d')
d['pit_lag_days'] = (pd.to_datetime(d.pit_filing_date) - pd.to_datetime(d.period_end)).dt.days.astype('float64')
d['pit_match'] = True
d = d.sort_values('filed')
d = pd.merge_asof(d, lst[['snap_ts', 'cik', 'ticker']], left_on='filed', right_on='snap_ts', by='cik', direction='backward').drop(columns='snap_ts')
cols = ['cik', 'period_end', 'timeframe', 'ticker', 'filing_date', 'fiscal_year', 'fiscal_quarter', 'revenue', 'operating_income',
        'consolidated_net_income_loss', 'net_income_loss_attributable_common_shareholders', 'basic_earnings_per_share',
        'diluted_earnings_per_share', 'basic_shares_outstanding', 'diluted_shares_outstanding', 'ebitda', 'total_assets',
        'total_liabilities', 'total_equity', 'total_equity_attributable_to_parent', 'total_current_assets', 'total_current_liabilities',
        'cash_and_equivalents', 'filing_date_bs', 'net_cash_from_operating_activities', 'dividends', 'filing_date_cf',
        'adsh', 'form', 'is_first_report', 'period_end_fsds', 'pit_filing_date', 'pit_lag_days', 'pit_match', 'available_at']
d = d[cols].sort_values(['cik', 'period_end', 'timeframe', 'available_at'])
d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('rows', len(d), 'ciks', d.cik.nunique(), 'first-report rows', int(d.is_first_report.sum()), 'ticker null', f'{d.ticker.isna().mean():.1%}')
