#!/usr/bin/env python3
"""sec_13f_institutional_v1: institutional (Form 13F) ownership per ticker per quarter -> data/refdata/sec_13f_institutional_v1.parquet.
Source: refdata/sec_13f_holdings/*.parquet (SEC 13F-HR information tables, held, refreshed daily by refresh_misc.py).
Rows: one per (ticker, period_end). Columns: ticker, cusip, period_end, deadline (period_end + 45 days, rolled forward to the next weekday that is not an XNYS closure, as SEC
deadlines roll past weekends and holidays), n_holders (distinct managers),
inst_shares, inst_value_usd, shares_outstanding (fundamentals_pit_v1, latest row visible at available_at; absent for
multi-class issuers such as META/GOOGL/BRK, whose filings carry only per-class counts the source does not keep, so their pct is null), inst_own_pct (100 *
inst_shares / shares_outstanding; null when shares unknown or the ratio > 300), d_inst_shares, d_n_holders (vs the ticker's previous
quarter row), available_at.
Rules: share positions only (share_type SH, no put/call rows); per manager and period the LATEST original 13F-HR filed on or before the
deadline (13F-HR/A amendments are excluded: they mix restatements and add-on holdings and carry no flag to tell them apart); late filers
after the deadline are not counted. available_at = deadline + 1 day 12:00 ET: every counted filing is public by the deadline (filed
date, no acceptance time) and our daily 13F refresh (07:00 ET) has landed it by then. CUSIP -> ticker via cusip_ticker_ftd_v1: the symbol
whose FTD settlement range covers the deadline, else its latest symbol settled within 180 days before it, and only mappings whose
available_at <= the row's available_at. Rebuilt in full each run (deterministic from the inputs; a quarter's row never changes once its
deadline has passed unless the source file is restated). Last line starts 'sec_13f_institutional_v1'."""
import os, sys, duckdb
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
OUT = R + 'sec_13f_institutional_v1.parquet'
con = duckdb.connect()
con.execute(f"SET memory_limit='{os.environ.get('DUCK_MEM', '3GB')}'; SET threads={os.environ.get('DUCK_THREADS', '2')}; "
            "SET temp_directory='/tmp/duck'; SET preserve_insertion_order=false; SET TimeZone='UTC'")
CLOSED = [l.strip() for l in open('/mnt/nas/data/code/forks/mcp_polygon/data/registry/xnys_closures.txt') if l[:1].isdigit()]
con.execute("CREATE TEMP TABLE closed AS SELECT unnest(?::DATE[]) AS d", [CLOSED])
con.execute(f"""
CREATE TEMP VIEW h AS
SELECT manager_cik, accession, filed::DATE AS filed, period_of_report::DATE AS period_end, upper(cusip) AS cusip, shares, value_usd, filename
FROM read_parquet('{R}sec_13f_holdings/*.parquet', union_by_name=true, filename=true)
WHERE submission_type = '13F-HR' AND share_type = 'SH' AND put_call IS NULL AND shares > 0
  AND month(period_of_report) IN (3, 6, 9, 12);
CREATE TEMP TABLE filings AS SELECT DISTINCT manager_cik, period_end, accession, filed, filename FROM h;
CREATE TEMP TABLE dl AS
SELECT period_end, min(d) AS deadline FROM (
  SELECT p.period_end, (p.period_end + INTERVAL (k) DAY)::DATE AS d FROM (SELECT DISTINCT period_end FROM filings) p, range(45, 56) r(k))
WHERE isodow(d) < 6 AND d NOT IN (SELECT d FROM closed) GROUP BY ALL;
CREATE TEMP TABLE pick AS
SELECT manager_cik, period_end, arg_max(accession, filed) AS accession
FROM (SELECT DISTINCT manager_cik, period_end, accession, filed FROM filings) JOIN dl USING (period_end) WHERE filed <= deadline
GROUP BY ALL;
""")
# One quarter at a time, reading only the files that hold its counted filings; holdings are never stored: the job has 4 GB with /tmp in RAM
# (server3, cluster 12-26).
for n, (p, files) in enumerate(con.execute("SELECT period_end, list(DISTINCT filename) FROM pick JOIN filings USING (manager_cik, period_end, accession) "
                                          "GROUP BY 1 ORDER BY 1").fetchall()):
    con.execute(f"""{'INSERT INTO agg' if n else 'CREATE TEMP TABLE agg AS'}
SELECT h.cusip, h.period_end, count(DISTINCT h.manager_cik) AS n_holders, sum(h.shares)::BIGINT AS inst_shares,
       sum(h.value_usd)::BIGINT AS inst_value_usd
FROM h JOIN dl USING (period_end) JOIN pick USING (manager_cik, period_end, accession)
WHERE h.period_end = DATE '{p}' AND h.filename IN ({', '.join(repr(x) for x in files)}) AND h.filed <= dl.deadline GROUP BY ALL""")
con.execute(f"""
CREATE TEMP TABLE a AS
SELECT agg.*, dl.deadline,
       timezone('UTC', ((dl.deadline + INTERVAL 1 DAY)::TIMESTAMP + INTERVAL 12 HOUR) AT TIME ZONE 'America/New_York') AS available_at
FROM agg JOIN dl USING (period_end);
CREATE TEMP TABLE m AS SELECT upper(cusip) AS cusip, symbol, first_settlement::DATE AS fs, last_settlement::DATE AS ls, available_at AS map_at
FROM read_parquet('{R}cusip_ticker_ftd_v1.parquet');
CREATE TEMP TABLE t AS
SELECT a.*, m.symbol AS ticker FROM a LEFT JOIN m ON m.cusip = a.cusip AND m.map_at <= a.available_at
  AND m.ls >= a.deadline - INTERVAL 180 DAY AND m.fs <= a.deadline
QUALIFY row_number() OVER (PARTITION BY a.cusip, a.period_end ORDER BY (m.ls >= a.deadline) DESC NULLS LAST, m.ls DESC NULLS LAST) = 1;
""")
con.execute(f"""
CREATE TEMP TABLE s AS SELECT ticker, available_at_utc AS s_at, shares_outstanding FROM read_parquet('{R}fundamentals_pit_v1.parquet')
WHERE shares_outstanding > 0 ORDER BY ticker, s_at;
CREATE TEMP TABLE j AS
SELECT t.*, s.shares_outstanding FROM (SELECT * FROM t WHERE ticker IS NOT NULL) t ASOF LEFT JOIN s ON t.ticker = s.ticker AND t.available_at >= s.s_at;
""")
df = con.execute("""
WITH k AS (SELECT * FROM j QUALIFY row_number() OVER (PARTITION BY ticker, period_end ORDER BY inst_shares DESC) = 1)
SELECT ticker, cusip, period_end, deadline, n_holders, inst_shares, inst_value_usd, shares_outstanding,
       CASE WHEN shares_outstanding > 0 AND inst_shares / shares_outstanding <= 3 THEN 100.0 * inst_shares / shares_outstanding END AS inst_own_pct,
       inst_shares - lag(inst_shares) OVER w AS d_inst_shares, n_holders - lag(n_holders) OVER w AS d_n_holders, available_at
FROM k WINDOW w AS (PARTITION BY ticker ORDER BY period_end) ORDER BY period_end, ticker
""").df()
df['period_end'] = df['period_end'].astype('datetime64[us]').dt.strftime('%Y-%m-%d')
df['deadline'] = df['deadline'].astype('datetime64[us]').dt.strftime('%Y-%m-%d')
df['available_at'] = df['available_at'].dt.tz_localize('UTC') if df['available_at'].dt.tz is None else df['available_at']
df['available_at'] = df['available_at'].astype('datetime64[us, UTC]')
for c in ('d_inst_shares', 'd_n_holders'): df[c] = df[c].astype('Int64')
# LABELS (quantum-data 12-25, plan:P20): computed_at = when this row's values were first computed, carried from the previous file while
# the values are unchanged; avail_basis = history (held at the first capture, 2026-12-18) | live. The store serves history at available_at.
import pandas as pd
def label(df, old, now):
    k, v = ['period_end', 'ticker'], [c for c in df.columns if c not in ('period_end', 'ticker')]
    if 'computed_at' not in old: old = old.assign(avail_basis='history', computed_at=pd.Timestamp('2026-12-18T17:42:47Z'))
    m = df[k].merge(old, on=k, how='left', validate='1:1')
    same = m.computed_at.notna().to_numpy()
    for c in v: same &= ((df[c].reset_index(drop=True) == m[c]) | (df[c].reset_index(drop=True).isna() & m[c].isna())).fillna(False).to_numpy(bool)
    return df.assign(avail_basis=m.avail_basis.where(same, 'live').to_numpy(), computed_at=pd.DatetimeIndex(m.computed_at.where(same, now)).as_unit('us'))
df = label(df, pd.read_parquet(OUT), pd.Timestamp.now(tz='UTC').floor('s'))
sys.path.insert(0, '/mnt/nas/data/code/forks/mcp_polygon/data/registry/builders'); import _atomic  # noqa: F401
df.to_parquet(OUT, index=False)
print(f'sec_13f_institutional_v1 {len(df)} rows tickers={df.ticker.nunique()} periods={df.period_end.min()}..{df.period_end.max()} '
      f'pct_nonnull={df.inst_own_pct.notna().mean():.3f} median_pct={df.inst_own_pct.median():.1f}')
