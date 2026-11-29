#!/usr/bin/env python3
"""earnings_event_bars: one row per (event x 1-min bar), announce-30min .. next regular close (see window rule). NO EPS/estimates/surprise columns.
Events: benzinga_earnings_schedule date_status=confirmed (dedupe latest last_updated), 2014-06-01..lane end, PIT liquidity gate: trailing-60d median
dollar volume through D-1 >= $2M on the announce date. Announce stamp = Benzinga schedule date+time (America/New_York), NOT SEC acceptance; time==00:00:00 => time_known=0.
Window: announce_ts-30m .. close(16:00 ET) of the reaction session. Reaction session = announce day if announce < 16:00 ET (or time unknown), else next trading day. Window also spans
announce day when reaction session is next day. Bars only exist for minutes with trades; prices UNADJUSTED (split_in_window flags events with a split ex-date in [A-1, reaction day]).
Columns (bars): event_id,ticker,event_date,announce_ts_utc,time_known,session_date,bar_start_ts(utc),avail_ts(=bar_start+60s),o,h,l,c,v,n,is_rth,
 cum_hi,cum_lo,cum_v_rth (reaction-session, RTH-only running values through this bar),range_x_atr (cum_hi-cum_lo)/atr20_abs,or{5,15,30}_hi/lo (set once the RTH opening range has completed, else NaN),
 brk{5,15,30} (+1 close>or_hi,-1 close<or_lo,0 else, NaN before the OR window completes),vol_x_base (cum_v_rth / median daily volume of prior 20 sessions).
Events file earnings_event_bars_events.parquet: per-event gap (reaction RTH open / prior RTH close -1), atr20_abs, base_vol20, split_in_window, n_bars,
 available_at (UTC) = reaction-session 16:00 ET + 60 s: the last input of the row (n_bars counts window bars through that close; gap needs the
 reaction open; atr20/base_vol20 are prior sessions) exists then (massive/pa1, registry-check: no event_time_col/avail). event_time = announce_ts.
 `add-available` backfills available_at in place (rows and other columns untouched).
Usage: earnings_event_bars.py [YYYY ...]"""
import os,sys,glob,numpy as np,pandas as pd,pyarrow.parquet as pq,pyarrow.dataset as ds
from multiprocessing import Pool
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';O=D+'earnings_event_bars/';os.makedirs(O,exist_ok=True)
L='/mnt/store/zpolygon/us_stocks_sip/minute_aggs_v1/'
ET='America/New_York'
def load_events():
    e=pd.read_parquet(D+'benzinga_earnings_schedule.parquet');e=e[e.date_status=='confirmed'].sort_values('last_updated').drop_duplicates(['ticker','date'],keep='last')
    s=pd.read_parquet(D+'stock_day_aggs_unadj.parquet',columns=['date','ticker','o','h','l','c','v'],filters=[('ticker','in',sorted(set(e.ticker)))]);s['date']=pd.to_datetime(s.date);s=s[s.date>='2014-01-01']   # earnings tickers only: all 36.8k tickers peaked 8.9GB in load_events (11-14)
    days=sorted(s.date.unique());last=pd.Timestamp(s.date.max())
    # lane end = newest minute-aggs day on server5 (key on the manifest); daily bars can run a day ahead of the minute lane (2026-11-14)
    while last>pd.Timestamp('2014-06-01') and not os.path.exists(f'{L}{last:%Y}/{last:%m}/{last:%Y-%m-%d}.parquet.manifest.json'):last-=pd.Timedelta(days=1)
    days=[d for d in days if pd.Timestamp(d)<=last];s=s[s.date<=last]
    s['dv']=s.c*s.v;w=s.pivot_table(index='date',columns='ticker',values='dv').sort_index()   # earnings tickers only: the all-ticker pivot OOMKilled at 12Gi (11-14)
    med=w.rolling(60,min_periods=40).median().shift(1)
    e['event_date']=pd.to_datetime(e.date);e=e[(e.event_date>='2014-06-01')&(e.event_date<=last)]
    e['time_known']=(e.time.astype(str)!='00:00:00').astype(int)
    st=med.stack().rename('mdv').reset_index();e=e.merge(st,left_on=['event_date','ticker'],right_on=['date','ticker'],how='left',suffixes=('','_s'))
    e=e[e.mdv>=2e6].reset_index(drop=True)
    return e,s,np.array(days,dtype='datetime64[ns]')
def nextday(days,d):  # first trading day strictly after d
    i=np.searchsorted(days,np.datetime64(d),side='right');return days[i] if i<len(days) else None
def sameorafter(days,d):
    i=np.searchsorted(days,np.datetime64(d),side='left');return days[i] if i<len(days) else None
def getbars(a):
    day,tick=a
    f=f'{L}{day:%Y}/{day:%m}/{day:%Y-%m-%d}.parquet'
    if not os.path.exists(f):return None
    t=ds.dataset(f).to_table(filter=ds.field('ticker').isin(list(tick)))
    d=t.to_pandas();d['day']=day;return d
def available(sess):
    return (pd.DatetimeIndex(sess).normalize()+pd.Timedelta(hours=16,seconds=60)).tz_localize(ET).tz_convert('UTC')
if __name__=='__main__' and sys.argv[1:]==['add-available']:
    p=os.environ.get('EEB_EVENTS',D+'earnings_event_bars_events.parquet');e=pd.read_parquet(p);n=len(e);c=list(e.columns)
    e['available_at']=available(e.sess);assert len(e)==n and list(e.columns)[:len(c)]==c
    e.to_parquet(p+'.tmp',index=False);os.replace(p+'.tmp',p);print('available_at added',n,e.available_at.min(),e.available_at.max());sys.exit(0)
if __name__=='__main__':
    ev,s,days=load_events()
    # announce ts
    tm=ev.time.astype(str)
    ann=pd.to_datetime(ev.event_date.dt.strftime('%Y-%m-%d')+' '+tm).dt.tz_localize(ET,ambiguous='NaT',nonexistent='shift_forward')
    ev['announce_ts']=ann.dt.tz_convert('UTC')
    ev=ev[ev.announce_ts.notna()].copy()
    after=(ev.time_known==1)&(tm[ev.index].str[:5]>='16:00')
    # trading-day alignment: announce on non-trading day -> first trading day on/after
    A=[sameorafter(days,d) for d in ev.event_date];ev['A']=A;ev=ev[ev.A.notna()].copy()
    ev['sess']=[nextday(days,a) if af else a for a,af in zip(ev.A,after.reindex(ev.index))]
    ev=ev[ev.sess.notna()].copy();ev['A']=pd.to_datetime(ev.A);ev['sess']=pd.to_datetime(ev.sess)
    ev['event_id']=ev.ticker+'_'+ev.event_date.dt.strftime('%Y%m%d')
    ev['win_start']=ev.announce_ts-pd.Timedelta(minutes=30)
    # when announce is after-hours on A or unknown-time, window days = A and sess
    sp=pd.read_parquet(D+'splits.parquet',columns=['ticker','execution_date']);sp['execution_date']=pd.to_datetime(sp.execution_date)
    yrs=sys.argv[1:] or sorted({str(y) for y in ev.sess.dt.year.unique()})
    ev_all=[]
    for y in yrs:
      ey=ev[ev.sess.dt.year==int(y)];parts=[]
      for mo in sorted(ey.sess.dt.month.unique()):   # month chunks: a whole year OOMKilled at 12Gi (2026, 11-14)
        e=ey[ey.sess.dt.month==mo]
        need={}
        for r in e.itertuples():
            for d in {r.A,r.sess}: need.setdefault(d,set()).add(r.ticker)
        with Pool(4) as pool:
            bars=[b for b in pool.map(getbars,[(pd.Timestamp(d),tuple(t)) for d,t in need.items()],chunksize=2) if b is not None and len(b)]
        if not bars:continue
        b=pd.concat(bars,ignore_index=True);del bars;b['ts']=pd.to_datetime(b.window_start,unit='ns',utc=True)
        b=b.rename(columns={'open':'o','high':'h','low':'l','close':'c','volume':'v','transactions':'n'})[['ticker','day','ts','o','h','l','c','v','n']]
        el=pd.concat([e[['event_id','ticker','event_date','announce_ts','time_known','win_start','A','sess']].assign(day=e.A),
                      e[e.A!=e.sess][['event_id','ticker','event_date','announce_ts','time_known','win_start','A','sess']].assign(day=e.sess[e.A!=e.sess])])
        m=el.merge(b,on=['ticker','day'])
        del b,el
        m=m[(m.ts>=m.win_start)]
        loc=m.ts.dt.tz_convert(ET);m['is_rth']=((loc.dt.hour*60+loc.dt.minute)>=570)&((loc.dt.hour*60+loc.dt.minute)<960)
        # end: close of reaction session (<16:00 ET on sess)
        m=m[(m.day<m.sess)|((m.day==m.sess)&(loc.dt.hour*60+loc.dt.minute<960))]
        m=m[m.day>=m.A]
        m=m.sort_values(['event_id','ts']).reset_index(drop=True)
        # baselines from daily bars (prior sessions < A)
        dd=s[['date','ticker','h','l','c','v']].copy();dd=dd.sort_values(['ticker','date'])
        pc=dd.groupby('ticker').c.shift(1);tr=np.maximum.reduce([dd.h-dd.l,(dd.h-pc).abs(),(dd.l-pc).abs()])
        dd['tr']=tr;dd['atr20']=dd.groupby('ticker').tr.transform(lambda z:z.rolling(20,min_periods=10).mean()).groupby(dd.ticker).shift(1)
        dd['base_vol20']=dd.groupby('ticker').v.transform(lambda z:z.rolling(20,min_periods=10).median()).groupby(dd.ticker).shift(1)
        dd['prev_c']=pc
        bs=dd.set_index(['ticker','date'])
        key=list(zip(e.ticker,e.A));att=bs.reindex(key)[['atr20','base_vol20']];att.index=e.index
        e=e.assign(atr20_abs=att.atr20,base_vol20=att.base_vol20)
        m=m.merge(e[['event_id','atr20_abs','base_vol20']],on='event_id')
        r=m[m.is_rth&(m.day==m.sess)].copy()
        r['cum_hi']=r.groupby('event_id').h.cummax();r['cum_lo']=r.groupby('event_id').l.cummin();r['cum_v_rth']=r.groupby('event_id').v.cumsum()
        r['mi']=(r.ts.dt.tz_convert(ET).dt.hour*60+r.ts.dt.tz_convert(ET).dt.minute)-570
        for N in (5,15,30):
            g=r[r.mi<N].groupby('event_id');hi=g.h.max();lo=g.l.min()
            r[f'or{N}_hi']=r.event_id.map(hi).where(r.mi>=N);r[f'or{N}_lo']=r.event_id.map(lo).where(r.mi>=N)
            r[f'brk{N}']=np.where(r.mi<N,np.nan,np.where(r.c>r[f'or{N}_hi'],1,np.where(r.c<r[f'or{N}_lo'],-1,0)))
        r['range_x_atr']=(r.cum_hi-r.cum_lo)/r.atr20_abs;r['vol_x_base']=r.cum_v_rth/r.base_vol20
        cols=[c for c in r.columns if c not in m.columns or c in('is_rth',)]
        m=m.merge(r[['event_id','ts']+[c for c in r.columns if c.startswith(('cum_','or','brk','range_x','vol_x'))]],on=['event_id','ts'],how='left')
        m['avail_ts']=m.ts+pd.Timedelta(seconds=60)
        out=m.rename(columns={'ts':'bar_start_ts','announce_ts':'announce_ts_utc','sess':'session_date'}).drop(columns=['win_start','A','day','mi'],errors='ignore')
        pf=O+y+f'.m{mo:02d}.part';out.to_parquet(pf,index=False);parts.append(pf)
        # events
        fo=r.groupby('event_id').o.first()
        prevc=dd.set_index(['ticker','date']).prev_c.reindex(list(zip(e.ticker,e.sess))).values
        ee=e.assign(gap=(e.event_id.map(fo).values/prevc-1),n_bars=e.event_id.map(out.groupby('event_id').size()).values)
        sx=sp.groupby('ticker').execution_date.apply(lambda z:np.sort(z.values)).to_dict()
        def spf(r_):
            z=sx.get(r_.ticker)
            if z is None:return False
            i=np.searchsorted(z,np.datetime64(r_.A-pd.Timedelta(days=1)));return bool(i<len(z) and z[i]<=np.datetime64(r_.sess))
        ee['split_in_window']=[spf(r_) for r_ in ee.itertuples()]
        ev_all.append(ee[['event_id','ticker','event_date','announce_ts','time_known','sess','atr20_abs','base_vol20','gap','n_bars','split_in_window']])
        print(y,mo,len(e),'events',len(out),'bar rows',flush=True);del out,m,r
      if parts:
        import pyarrow as pa;scs=[pq.read_schema(f) for f in parts];fl=[]   # per-column type across months: float if any month is float, else first non-null type
        for n in scs[0].names:
            ts=[x.field(n).type for x in scs if n in x.names];nn=[t for t in ts if not pa.types.is_null(t)]
            fl.append(pa.field(n,pa.float64() if any(pa.types.is_floating(t) for t in nn) else (nn[0] if nn else pa.null())))
        sch=pa.schema(fl);w=pq.ParquetWriter(O+y+'.parquet.part',sch)
        for f in parts:w.write_table(pq.read_table(f).cast(sch));os.remove(f)
        w.close();os.replace(O+y+'.parquet.part',O+y+'.parquet')
    if ev_all:
        p=D+'earnings_event_bars_events.parquet';new=pd.concat(ev_all,ignore_index=True)
        if os.path.exists(p) and sys.argv[1:]:
            old=pd.read_parquet(p);new=pd.concat([old[~old.sess.dt.year.astype(str).isin(yrs)],new])
        new['available_at']=available(new.sess);new.to_parquet(p,index=False);print('events',len(new))
