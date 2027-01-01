#!/usr/bin/env python3
"""cusip_ticker_ftd_v1 (thread-tradedesk-105, crowd f13_flow/f13_crowd): point-in-time CUSIP -> ticker map from the SEC fails-to-deliver
history kept by apis (/mnt/nas/data/code/apis/ftd/data/ftd.parquet, every SEC FTD file 2004-> now, one row per settlement date x CUSIP).
One row per (cusip, symbol) run: consecutive settlement dates with the same symbol; a CUSIP whose symbol changes and changes back gets two runs.
Columns: cusip, symbol, description (latest in run), first_settlement, last_settlement, available_at (UTC: publish time of the file
that first showed this pairing = that file's sec_ftd_semimonthly.available_at, as signed in the registry; files before 2009-07 are not in that table: apis'
publish date, 00:00 America/New_York of the next day, and 26 days later where apis only estimates it as period end + 15 d, so period end + 41 d as in the
signed table; until 01-01-2027 apis' estimates were used everywhere, about 25 days early for nearly all files to mid-2020), available_at_estimated, n_days (distinct settlement dates).
2004-04-01 is in two SEC files (2004q1 and 2004q2): the earlier publish date counts (01-01-2027; before, either could win).
Runs nightly in massive-regen-heavy; does nothing unless the source file is newer than the table.
Coverage is only securities that ever had a fail - 81% (2001) .. 98% (2008) of 13F text-era holding rows by CUSIP. Run: python3 cusip_ticker_ftd.py"""
import sys, os, duckdb, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import _atomic  # noqa: F401
SRC = '/mnt/nas/data/code/apis/ftd/data/ftd.parquet'
FTD_AT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_ftd_semimonthly.parquet'
OUT = os.environ.get('OUT', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/cusip_ticker_ftd_v1.parquet')
if os.path.exists(OUT) and os.path.getmtime(OUT) >= os.path.getmtime(SRC):
    print('cusip_ticker_ftd_v1: source unchanged since the last build'); sys.exit(0)
duckdb.sql("SET memory_limit='2500MB'; SET threads=2; SET temp_directory='/tmp/duck'; SET TimeZone='UTC'")
d = duckdb.sql(f"""
with p as (select file, max(available_at) pub from '{FTD_AT}' group by 1),
s as (select cusip, upper(trim(symbol)) symbol, settlementDate d, description, availableAtEstimated e,
             coalesce(p.pub, (availableAt + interval 1 day + case when availableAtEstimated then interval 26 day else interval 0 day end)::timestamp
                             at time zone 'America/New_York') a
           from '{SRC}' left join p on p.file = sourceFile where cusip is not null and symbol is not null and trim(symbol)<>''),
r as (select *, case when symbol = lag(symbol) over (partition by cusip order by d) then 0 else 1 end brk from s),
g as (select *, sum(brk) over (partition by cusip order by d rows unbounded preceding) run from r)
select cusip, symbol, arg_max(description, d) description, min(d) first_settlement, max(d) last_settlement,
       timezone('UTC', arg_min(a, (d, a))) available_at,
       arg_min(e, (d, a)) available_at_estimated, count(distinct d) n_days
from g group by cusip, symbol, run order by cusip, first_settlement""").df()
d['available_at'] = d.available_at.dt.tz_localize('UTC')
if os.path.exists(OUT):
    n = len(pd.read_parquet(OUT, columns=['cusip']))
    if len(d) < 0.99 * n: sys.exit(f'REFUSED: {len(d)} runs, the table holds {n}')
d.to_parquet(OUT, index=False)
print('rows', len(d), 'cusips', d.cusip.nunique(), 'range', d.first_settlement.min(), d.last_settlement.max())
