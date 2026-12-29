"""Per-ticker daily quoted half-spread (bps) for a FIXED ETF list (tradedesk international universe.txt, 50 tickers) -> refdata/stock_spread_etf_daily_v1.parquet (shards in refdata/_shards_stock_spread_etf/).
Same method and columns as stock_spread_daily (see its docstring): NBBO-style best bid/ask updates, regular hours 09:30-16:00 ET, med and time-weighted half-spread bps; available_at: stamp() below (rule before 2026-11-26, merge write time after). Universe is the FIXED list (not top-1000), so no look-ahead selection but also no membership filter: a ticker simply has no rows before it traded.
Usage: stock_spread_etf.py UNIVERSE_FILE [START END] | merge. Resumable, one process, run at nice 19.
SE_NAME=<dataset> (default stock_spread_etf_daily_v1) selects output refdata/<SE_NAME>.parquet and shards refdata/_shards_<SE_NAME>/.
SE_EXCL_SH=<shard dir> (FWD mode, lab-11 2026-11-12: stock_spread_fwd_daily_v1): per day, compute only universe tickers ABSENT from that
day's shard in SE_EXCL_SH (e.g. the stock_spread_daily_v2 shards); a day whose exclusion shard does not exist yet is deferred. An existing
day shard is TOPPED UP with tickers newly added to the universe file (the list is rewritten daily), never recomputed.
SE_PAIRS=<parquet of (ticker, date)> (FILL mode, quantum-lab 11-29 c2ac56a1/1e9b136c: stock_spread_fill_daily_v1): per day, compute only the
tickers listed for that date (the lab panel's (ticker, date) with adv20 >= $20M that no other spread lane has); the universe argument is ignored.
merge adds derivable_at (D 16:00 ET, the end of the quote window) and src ('sip_quotes_rth', the same quote-by-quote method as v1/v2)."""
import os,sys,glob,numpy as np,pandas as pd,pyarrow.parquet as pq
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';NAME=os.environ.get('SE_NAME','stock_spread_etf_daily_v1');SH=R+('_shards_stock_spread_etf/' if NAME=='stock_spread_etf_daily_v1' else '_shards_'+NAME+'/');EX=os.environ.get('SE_EXCL_SH');Q='/mnt/store/zpolygon/us_stocks_sip/quotes_v1/';CH=int(os.environ.get('SS_CH','100'));PAIRS=os.environ.get('SE_PAIRS')
def days():
    return sorted(int(os.path.basename(p)[:10].replace('-','')) for m in glob.glob(Q+'*/*') for p in glob.glob(m+'/*.parquet'))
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
    """available_at (quantum-data + quantum-navigator 11-27). A (date, ticker) keeps the stamp it has in O; one new to this merge gets this merge's
    wall-clock write time (ceil to the minute + 10 min, so the stamp never precedes the os.replace below), old dates included (12-29: a name filled
    back to November was not there in November). Only a first build (no O with stamps) uses the rule for sessions before CUT: next XNYS session after
    D at 23:59 ET (the 23:00 ET Mon-Fri build merges D by ~23:40 that night)."""
    import json
    CUT=pd.Timestamp('2026-11-26');ss=pd.DatetimeIndex(sorted(json.load(open('/mnt/nas/data/quantum/refdata/calendar/us_equity_sessions.json'))['sessions']))
    ds=pd.Series(pd.DatetimeIndex(d.date),index=d.index)
    rule=pd.Series((ss[np.searchsorted(ss.values,ds.values,side='right')]+pd.Timedelta(hours=23,minutes=59)).tz_localize('America/New_York').tz_convert('UTC'),index=d.index)
    now=pd.Timestamp.now(tz='UTC').ceil('min')+pd.Timedelta(minutes=10);w=pd.Series(now,index=d.index)
    if os.path.exists(O) and 'available_at' in pq.read_schema(O).names:   # keyed (date, ticker): a ticker added later to an old date is new
        o=pd.read_parquet(O,columns=['date','ticker','available_at']);o['date']=pd.DatetimeIndex(o.date)
        k=d[['date','ticker']].assign(date=ds.values).merge(o.drop_duplicates(['date','ticker']),on=['date','ticker'],how='left')
        w=pd.Series(pd.to_datetime(k.available_at.values,utc=True),index=d.index).fillna(now)
        return pd.to_datetime(w,utc=True)
    return rule.where(ds<CUT,pd.to_datetime(w,utc=True))
def main():
    os.makedirs(SH,exist_ok=True)
    if sys.argv[1:]==['merge']:
        d=pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(SH+'*-*-*.parquet'))],ignore_index=True)
        d['available_at']=stamp(d,R+NAME+'.parquet')
        if PAIRS:   # FILL mode: when the row's inputs existed (D 16:00 ET) and which method made it
            d['derivable_at']=(pd.DatetimeIndex(d.date).normalize()+pd.Timedelta(hours=16)).tz_localize('America/New_York').tz_convert('UTC');d['src']='sip_quotes_rth'
        d.to_parquet(R+NAME+'.parquet.tmp',index=False);os.replace(R+NAME+'.parquet.tmp',R+NAME+'.parquet');print('merged',len(d),d.ticker.nunique(),d.date.min(),d.date.max());return
    import re
    if PAIRS:
        PR=pd.read_parquet(PAIRS,columns=['ticker','date']);PR['date']=pd.to_datetime(PR.date).dt.normalize()
        BYDAY={k:sorted(set(g.ticker)) for k,g in PR.groupby('date')};uni=sorted(set(PR.ticker))
    else:uni=[l.strip() for l in open(sys.argv[1]) if re.fullmatch(r'[A-Z][A-Z0-9.]{0,9}',l.strip())]   # equity symbols only: FWD-TICKERS also carries prediction-market token ids (11-12)
    lo=sys.argv[2] if len(sys.argv)>3 else '0000'
    da=pd.read_parquet(R+'stock_day_aggs_unadj.parquet',columns=['date','ticker','c','v'],filters=[('date','>=',lo),('ticker','in',uni)]).copy()
    da['dv']=da.c*da.v;da['date']=pd.to_datetime(da.date)
    ds=[pd.Timestamp(str(x)) for x in days()]
    if len(sys.argv)>3:ds=[x for x in ds if pd.Timestamp(sys.argv[2])<=x<=pd.Timestamp(sys.argv[3])]
    for day in ds:
        p=SH+day.strftime('%Y-%m-%d')+'.parquet'
        u=BYDAY.get(day,[]) if PAIRS else uni;have=None
        if PAIRS and not u:continue
        if EX:
            xp=EX.rstrip('/')+'/'+day.strftime('%Y-%m-%d')+'.parquet'
            if not os.path.exists(xp):print('DEFER_NO_EXCL',day.date(),flush=True);continue
            u=sorted(set(u)-set(pd.read_parquet(xp,columns=['ticker']).ticker))
        if os.path.exists(p):
            if not EX and not PAIRS:continue
            have=pd.read_parquet(p);u=sorted(set(u)-set(have.ticker))
        if (EX or PAIRS) and os.path.exists(p+'.tried'):u=sorted(set(u)-set(open(p+'.tried').read().split()))   # tickers already attempted with no quotes
        if not u:continue
        try:r=one(day,da,u)
        except OSError as e:
            print('SKIP_UNREADABLE',day.date(),str(e)[:80],flush=True);open('/tmp/spa/ss_etf_skipped.txt','a').write(str(day.date())+'\n');continue
        T=(lambda:open(p+'.tried','a').write('\n'.join(u)+'\n')) if (EX or PAIRS) else (lambda:None)
        if r is None:T();continue
        if have is not None:r=pd.concat([have,r],ignore_index=True)
        dvd=da[da.date==day].set_index('ticker').dv;dv=r.ticker.map(dvd)   # da holds only this run's universe: a topped-up shard keeps the values it has (12-29)
        r['dollar_volume']=r['dollar_volume'].fillna(dv) if 'dollar_volume' in r else dv
        r.to_parquet(p+'.tmp',index=False);os.replace(p+'.tmp',p);T();print(day.date(),len(r),flush=True)
main()
