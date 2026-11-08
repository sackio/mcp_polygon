"""stock_spread_daily_v1_flags: per (date, ticker) quality flags for stock_spread_daily_v1 (thread-tradedesk-29 2026-11-08: TLT tw spreads of
775-2,604 bp on 2003-12-24, 2005-11-25 and 2006-07-03).
Cause measured: v1's time-weighted mean weights the last quote until 16:00 even on NYSE EARLY-CLOSE days (13:00), so a wide post-close quote
dominates tw_half_spread_bps; the per-quote median (med_half_spread_bps) is unaffected (TLT 2006-07-03: med 1.19 vs tw 2,604).
Columns: date, ticker, early_close (XNYS close before 16:00, from exchange_calendars), tw_med_ratio, tw_vs_20d (tw / trailing 20-row median tw of
the ticker, excluding the day), thin (n_valid < 50), suspect = early_close | tw_med_ratio>5 | tw_vs_20d>10 | thin.
Use: on suspect rows, take med_half_spread_bps or treat the day as no quote. Usage: stock_spread_daily_flags.py [IN] [OUT]"""
import sys,os,numpy as np,pandas as pd,pyarrow.parquet as pq,exchange_calendars as xc
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
IN=sys.argv[1] if len(sys.argv)>1 else D+'stock_spread_daily_v1.parquet'
OUT=sys.argv[2] if len(sys.argv)>2 else D+'stock_spread_daily_v1_flags.parquet'
d=pq.read_table(IN,columns=['date','ticker','n_valid','med_half_spread_bps','tw_half_spread_bps']).to_pandas()
d=d.sort_values(['ticker','date']).reset_index(drop=True)
cal=xc.get_calendar('XNYS',start='2003-01-01')
cl=cal.schedule.close.dt.tz_convert('America/New_York')
early=set(pd.to_datetime(cl[cl.dt.hour<16].index.date))
d['early_close']=pd.to_datetime(d.date.dt.date).isin(early)
d['tw_med_ratio']=d.tw_half_spread_bps/d.med_half_spread_bps.where(d.med_half_spread_bps>0)
tr=d.groupby('ticker',sort=False).tw_half_spread_bps.transform(lambda x:x.shift(1).rolling(20,min_periods=5).median())
d['tw_vs_20d']=d.tw_half_spread_bps/tr.where(tr>0)
d['thin']=d.n_valid<50
d['suspect']=d.early_close|(d.tw_med_ratio>5)|(d.tw_vs_20d>10)|d.thin
o=d[['date','ticker','early_close','tw_med_ratio','tw_vs_20d','thin','suspect']]
o.to_parquet(OUT+'.part',index=False);os.replace(OUT+'.part',OUT)
print('rows',len(o),'early_close',int(o.early_close.sum()),'suspect',int(o.suspect.sum()),'early_days',len(early))
