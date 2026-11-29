"""Per-ticker daily quoted half-spread (bps) from raw SIP quotes -> refdata/stock_spread_daily_v1.parquet (merged from shards in refdata/_shards_stock_spread/YYYY-MM-DD.parquet).
Source: /mnt/store/zpolygon/us_stocks_sip/quotes_v1/YYYY/MM/YYYY-MM-DD.parquet (server5-local; rows are NBBO-style best bid/ask updates, sip_timestamp ns).
half_spread_bps = (ask-bid)/(ask+bid)*1e4 = (ask-bid)/(2*mid). Valid quote: bid>0, ask>bid. Regular hours 09:30:00<=t<16:00:00 America/New_York.
med_half_spread_bps = median over valid quotes (per quote). tw_half_spread_bps = time-weighted mean (each quote weighted by time until next quote, last until 16:00; locked/crossed/zero-price intervals EXCLUDED from numerator and denominator).
Universe per day: top UNIV (1000) tickers by DOLLAR VOLUME of the PRIOR calendar month (stock_day_aggs_unadj, sum c*v) -> no look-ahead. 2003-09-10 is the first day of stock_day_aggs; days before the first full prior month are skipped.
available_at: see stamp() - sessions before 2026-11-26 max(next XNYS session 23:59 ET, shard write + 10 min); later sessions the merge write time that first carried them. dollar_volume = same-day c*v.
derivable_at: D 16:00 ET, the end of the quote window the row is computed from (derivable(); quantum-navigator 11-28).
Usage: stock_spread_daily.py [START END] [--shard i/n]; resumable (skips existing shards); `merge` as sole arg merges shards. Run at nice 19, <=2 workers.
v2 (SS_V2=1, thread-tradedesk-114 2026-11-04): universe = top 1500 COMMON STOCKS (cik_ticker_map type CS/ADRC whose snapshot span covers
the month) by prior-month dollar volume; ETFs/funds/warrants/preferreds excluded. Rows for tickers already in that day's v1 shard are
copied from it (same method), only the rest are computed. Shards in _shards_stock_spread_v2/, output stock_spread_daily_v2.parquet."""
import os,sys,glob,numpy as np,pandas as pd,pyarrow.parquet as pq,pyarrow.compute as pc
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';SH=R+'_shards_stock_spread/';Q='/mnt/store/zpolygon/us_stocks_sip/quotes_v1/'
V2=os.environ.get('SS_V2')=='1'
if V2:SH=R+'_shards_stock_spread_v2/';SH1=R+'_shards_stock_spread/'
UNIV=1500 if V2 else 1000;CH=int(os.environ.get('SS_CH','100'))  # tickers per quote read; SS_CH=20 for 2024-07+ days (420M-row files OOM a 16Gi pod at 100)
def days():
    return sorted(int(os.path.basename(p)[:10].replace('-','')) for m in glob.glob(Q+'*/*') for p in glob.glob(m+'/*.parquet'))
_CS=None
def stocks(pm):
    global _CS
    if _CS is None:
        m=pd.read_parquet(R+'cik_ticker_map.parquet',columns=['ticker','type','first_snapshot','last_snapshot'])
        m=m[m.type.isin(['CS','ADRC'])].copy();m['a']=pd.to_datetime(m.first_snapshot).dt.to_period('M');m['b']=pd.to_datetime(m.last_snapshot).dt.to_period('M')+1;_CS=m
    return set(_CS[(_CS.a<=pm)&(_CS.b>=pm)].ticker)
def universe(da,ym):
    pm=(pd.Period(ym,'M')-1)
    x=da[da.ym==str(pm)]
    if V2 and not x.empty:x=x[x.ticker.isin(stocks(pm))]
    if x.empty:return None
    return x.groupby('ticker').dv.sum().nlargest(UNIV).index.tolist()
def one(day,da,uni):
    f=Q+f'{day:%Y}/{day:%m}/{day:%Y-%m-%d}.parquet'
    d0=int(pd.Timestamp(day.strftime('%Y-%m-%d')+' 09:30',tz='America/New_York').value);d1=int(pd.Timestamp(day.strftime('%Y-%m-%d')+' 16:00',tz='America/New_York').value)
    out=[]
    for i in range(0,len(uni),CH):
        T=uni[i:i+CH]
        t=pq.read_table(f,columns=['ticker','ask_price','bid_price','sip_timestamp'],filters=[('ticker','in',T)])
        if not t.num_rows:continue
        ts=t['sip_timestamp'].to_numpy();m=(ts>=d0)&(ts<d1)
        tk=t['ticker'].to_numpy(zero_copy_only=False)[m];a=t['ask_price'].to_numpy()[m];b=t['bid_price'].to_numpy()[m];ts=ts[m]
        df=pd.DataFrame({'ticker':tk,'a':a,'b':b,'ts':ts}).sort_values(['ticker','ts'],kind='stable')
        df['nx']=df.groupby('ticker').ts.shift(-1).fillna(d1).clip(upper=d1)
        df['w']=(df.nx-df.ts).clip(lower=0).astype(float)
        ok=(df.b>0)&(df.a>df.b);df['ok']=ok;df['h']=np.where(ok,(df.a-df.b)/(df.a+df.b)*1e4,np.nan)
        df['hw']=df.h*df.w;df['wv']=np.where(ok,df.w,0.0)
        g=df.groupby('ticker')
        r=pd.DataFrame({'n_quotes':g.size(),'n_valid':g.ok.sum(),'med_half_spread_bps':g.h.median(),'sw':g.hw.sum(),'wv':g.wv.sum()})
        r['tw_half_spread_bps']=r.sw/r.wv.replace(0,np.nan);out.append(r.drop(columns=['sw','wv']))
    if not out:return None
    r=pd.concat(out).reset_index();r['date']=pd.Timestamp(day.strftime('%Y-%m-%d'))
    return r
def stamp(d,O):
    """available_at (quantum-data + quantum-navigator 11-27). Sessions before CUT: rule = next XNYS session after D at 23:59 ET (the 23:00 ET
    Mon-Fri build merges D by ~23:40 that night). From CUT on: MEASURED - a (date, ticker) keeps the stamp it got when it first landed in O, and a date new
    to this merge gets this merge's wall-clock write time (ceil to the minute + 10 min, so the stamp never precedes the os.replace below)."""
    import json
    CUT=pd.Timestamp('2026-11-26');ss=pd.DatetimeIndex(sorted(json.load(open('/mnt/nas/data/quantum/refdata/calendar/us_equity_sessions.json'))['sessions']))
    ds=pd.Series(pd.DatetimeIndex(d.date),index=d.index)
    rule=pd.Series((ss[np.searchsorted(ss.values,ds.values,side='right')]+pd.Timedelta(hours=23,minutes=59)).tz_localize('America/New_York').tz_convert('UTC'),index=d.index)
    now=pd.Timestamp.now(tz='UTC').ceil('min')+pd.Timedelta(minutes=10);w=pd.Series(now,index=d.index)
    if os.path.exists(O) and 'available_at' in pq.read_schema(O).names:   # keyed (date, ticker): a ticker added later to an old date is new
        o=pd.read_parquet(O,columns=['date','ticker','available_at'],filters=[('date','>=',CUT)]);o['date']=pd.DatetimeIndex(o.date)
        k=d[['date','ticker']].assign(date=ds.values).merge(o.drop_duplicates(['date','ticker']),on=['date','ticker'],how='left')
        w=pd.Series(pd.to_datetime(k.available_at.values,utc=True),index=d.index).fillna(now)
    # before CUT the rule alone ran ahead of landing (shards 11-09..11-11, 11-17, 11-18 landed a day late; all history was backfilled 2026-10):
    # the stamp is also never before the shard's write + 10 min (shards are written once, then merged in the same run). quantum-reviewer 11-28
    sm={pd.Timestamp(os.path.basename(f)[:10]):pd.Timestamp(os.path.getmtime(f),unit='s',tz='UTC').ceil('min')+pd.Timedelta(minutes=10) for f in glob.glob(SH+'*.parquet')}
    land=pd.to_datetime(ds.map(sm),utc=True)
    rule=rule.where(land.isna()|(rule>=land),land)
    return rule.where(ds<CUT,pd.to_datetime(w,utc=True))
def derivable(d):
    """derivable_at (quantum-navigator 11-28, massive/pa2): when the row's inputs existed = D 16:00 ET, the end of the regular-hours quote
    window it is computed from (and D's close for dollar_volume). Not when this file had it: that is available_at, kept as stamped. A book that
    could have computed the spread itself from live quotes filters on derivable_at; one that reads this file filters on available_at."""
    return (pd.DatetimeIndex(d.date).normalize()+pd.Timedelta(hours=16)).tz_localize('America/New_York').tz_convert('UTC')
def main():
    os.makedirs(SH,exist_ok=True)
    if sys.argv[1:]==['add-derivable']:   # one-off (11-29): add derivable_at to the merged file in place; available_at and rows untouched
        O=R+('stock_spread_daily_v2.parquet' if V2 else 'stock_spread_daily_v1.parquet');d=pd.read_parquet(O);n=len(d);a=d.available_at.copy()
        d['derivable_at']=derivable(d);assert len(d)==n and d.available_at.equals(a)
        d.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O);print('derivable_at added',O,n,d.derivable_at.min(),d.derivable_at.max());return
    if sys.argv[1:]==['merge']:
        d=pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(SH+'*.parquet'))],ignore_index=True)
        O=R+('stock_spread_daily_v2.parquet' if V2 else 'stock_spread_daily_v1.parquet');d['available_at']=stamp(d,O);d['derivable_at']=derivable(d)
        d.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O);print('merged',len(d),d.date.min(),d.date.max());return
    a=[x for x in sys.argv[1:] if not x.startswith('--')];sh=[x for x in sys.argv[1:] if x.startswith('--shard')]
    i,n=(map(int,sh[0].split('=')[1].split('/')) if sh else (0,1))
    # only the months a range needs (prior month for the universe): the full 50M-row file alone is ~8 GB resident and OOMs a 16Gi pod (11-11/11-12)
    lo=str((pd.Timestamp(a[0]).to_period('M')-1).start_time.date()) if a else '0000'
    da=pd.read_parquet(R+'stock_day_aggs_unadj.parquet',columns=['date','ticker','c','v'],filters=[('date','>=',lo)])
    da['dv']=da.c*da.v;da['date']=pd.to_datetime(da.date);da['ym']=da.date.dt.to_period('M').astype(str)
    ds=[pd.Timestamp(str(x)) for x in days()]
    if a:ds=[x for x in ds if pd.Timestamp(a[0])<=x<=pd.Timestamp(a[1])]
    ds=[x for k,x in enumerate(ds) if k%n==i]
    uc={}
    for day in ds:
        p=SH+day.strftime('%Y-%m-%d')+'.parquet'
        if os.path.exists(p):continue
        ym=str(day.to_period('M'))
        if ym not in uc:uc[ym]=universe(da,ym)
        if not uc[ym]:continue
        u=uc[ym];old=None
        if V2 and os.path.exists(SH1+os.path.basename(p)):
            old=pd.read_parquet(SH1+os.path.basename(p));old=old[old.ticker.isin(u)].drop(columns=['dollar_volume'],errors='ignore');u=[t for t in u if t not in set(old.ticker)]
        try:r=one(day,da,u) if u else None
        except OSError as e:
            print('SKIP_UNREADABLE',day.date(),str(e)[:80],flush=True);open('/tmp/spa/ss_skipped.txt','a').write(str(day.date())+'\n');continue
        if old is not None:r=pd.concat([x for x in (old,r) if x is not None and len(x)],ignore_index=True)
        if r is None or not len(r):continue
        dvd=da[da.date==day].set_index('ticker').dv;r['dollar_volume']=r.ticker.map(dvd)
        r.to_parquet(p+'.tmp',index=False);os.replace(p+'.tmp',p);print(day.date(),len(r),flush=True)
if __name__=='__main__':main()
