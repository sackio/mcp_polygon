#!/usr/bin/env python3
"""cusip_ticker_ftd_v1 (thread-tradedesk-105, crowd f13_flow/f13_crowd): point-in-time CUSIP -> ticker map from the SEC fails-to-deliver
history kept by apis (/mnt/nas/data/code/apis/ftd/data/ftd.parquet, every SEC FTD file 2004-> now, one row per settlement date x CUSIP).
One row per (cusip, symbol) run: consecutive settlement dates with the same symbol; a CUSIP whose symbol changes and changes back gets two runs.
Columns: cusip, symbol, description (latest in run), first_settlement, last_settlement, available_at (UTC: SEC publish date of the
file that first showed this pairing, 00:00 America/New_York of the NEXT day), available_at_estimated, n_days.
Coverage is only securities that ever had a fail - 81% (2001) .. 98% (2008) of 13F text-era holding rows by CUSIP. Run: python3 cusip_ticker_ftd.py"""
import sys, os, duckdb
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import _atomic  # noqa: F401
SRC = '/mnt/nas/data/code/apis/ftd/data/ftd.parquet'
OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/cusip_ticker_ftd_v1.parquet'
d = duckdb.sql(f"""
with s as (select cusip, upper(trim(symbol)) symbol, settlementDate d, description, availableAt a, availableAtEstimated e
           from '{SRC}' where cusip is not null and symbol is not null and trim(symbol)<>''),
r as (select *, case when symbol = lag(symbol) over (partition by cusip order by d) then 0 else 1 end brk from s),
g as (select *, sum(brk) over (partition by cusip order by d rows unbounded preceding) run from r)
select cusip, symbol, arg_max(description, d) description, min(d) first_settlement, max(d) last_settlement,
       timezone('UTC', (arg_min(a, d) + interval 1 day)::timestamp at time zone 'America/New_York') available_at,
       arg_min(e, d) available_at_estimated, count(*) n_days
from g group by cusip, symbol, run order by cusip, first_settlement""").df()
d['available_at'] = d.available_at.dt.tz_localize('UTC')
d.to_parquet(OUT, index=False)
print('rows', len(d), 'cusips', d.cusip.nunique(), 'range', d.first_settlement.min(), d.last_settlement.max())
