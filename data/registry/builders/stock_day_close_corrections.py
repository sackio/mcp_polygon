"""stock_day_close_corrections: vendor day-agg closes contradicted by the same day's SIP minute bars -> refdata/stock_day_close_corrections_v2.parquet.
Candidates (from stock_day_aggs_unadj): c < 0.25 x prior close AND next close > 3 x c, prior close >= $1, v >= 100k; test symbols (Z*ZZT, *TEST) dropped.
Verification: minute_aggs_v1 for that day, regular hours 09:30-16:00 ET: rth_close = last minute close, rth_low = min low.
flag = vendor c differs from rth_close by > 50% -> the vendor close is a bad print (e.g. WB 2008-09-29: vendor c 0.01, rth_close 1.83).
Cols: date, ticker, vendor_o, vendor_l, vendor_c, vendor_v, prev_c, next_c, rth_close, rth_low, rth_minutes, flag. Rows with flag=False are
real moves (kept as evidence). v2 adds status (bad_print | real_move | unverified_no_minutes) and c_corrected (= rth_close on bad_print rows only, else null). Rerun = full rebuild (~minutes). Registered files are not edited."""
import os,re,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';M='/mnt/store/zpolygon/us_stocks_sip/minute_aggs_v1/'
d=pd.read_parquet(R+'stock_day_aggs_unadj.parquet',columns=['date','ticker','o','l','c','v']).sort_values(['ticker','date'])
g=d.groupby('ticker');d['prev_c']=g.c.shift(1);d['next_c']=g.c.shift(-1)
x=d[(d.c<0.25*d.prev_c)&(d.next_c>3*d.c)&(d.prev_c>=1)&(d.v>=1e5)&~d.ticker.str.match(r'^Z.ZZT$|TEST$')].copy()
out=[]
for day,grp in x.groupby('date'):
    f=f'{M}{day[:4]}/{day[5:7]}/{day}.parquet'
    if not os.path.exists(f):
        for r in grp.itertuples():out.append(dict(date=day,ticker=r.ticker,rth_close=None,rth_low=None,rth_minutes=0))
        continue
    m=pd.read_parquet(f,columns=['ticker','window_start','low','close'],filters=[('ticker','in',list(grp.ticker))])
    t=pd.to_datetime(m.window_start,unit='ns',utc=True).dt.tz_convert('America/New_York');mm=t.dt.hour*60+t.dt.minute
    m=m[(mm>=570)&(mm<960)].assign(t=t).sort_values('t')
    for r in grp.itertuples():
        z=m[m.ticker==r.ticker]
        out.append(dict(date=day,ticker=r.ticker,rth_close=z.close.iloc[-1] if len(z) else None,rth_low=z.low.min() if len(z) else None,rth_minutes=len(z)))
o=x.rename(columns={'o':'vendor_o','l':'vendor_l','c':'vendor_c','v':'vendor_v'}).merge(pd.DataFrame(out),on=['date','ticker'])
o['flag']=o.rth_close.notna()&((o.vendor_c-o.rth_close).abs()>0.5*o.rth_close)
o['status']=o.flag.map({True:'bad_print'}).fillna('').where(o.flag,o.rth_close.isna().map({True:'unverified_no_minutes',False:'real_move'}))
o['c_corrected']=o.rth_close.where(o.flag)   # non-null ONLY on bad_print rows: safe to apply wholesale
o.sort_values(['date','ticker']).to_parquet(R+'stock_day_close_corrections_v2.parquet',index=False)
print('candidates',len(o),'flagged',int(o.flag.sum()),'no_minutes',int((o.rth_minutes==0).sum()))
