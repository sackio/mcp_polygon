"""Per-ticker daily quoted half-spread (bps) from raw SIP quotes for S&P 400/500/600 add/delete names around index events
-> refdata/stock_spread_index_events_v1.parquet (shards in refdata/_shards_stock_spread_idx/YYYY-MM-DD.parquet).
Same method and columns as stock_spread_daily.py (one() copied verbatim): RTH 09:30-16:00 ET, valid quote bid>0 & ask>bid,
med_half_spread_bps per quote, tw_half_spread_bps time-weighted.
Universe per day: every added_symbol/removed_symbol in sp_index_changes (2010+, delisted included, symbol as printed
at the event) whose effective date is within +-60 TRADING days (quote-file days) of the day.
Closing auction (from trades_v1): the largest print 15:59:59-16:30 ET carrying condition 8 (UTP closing print) or
19 (CTA closing trade) -> close_auction_price, close_auction_size, close_auction_exchange; null if none. event_tickers are as of the event, so a
later ticker change is not followed.
available_at = date+1 04:00 America/New_York (INFERRED, same as stock_spread_daily).
Usage: stock_spread_index_events.py [START END] [--shard i/n] | merge . Resumable. nice 19, after RTH."""
import os,sys,glob,numpy as np,pandas as pd,pyarrow.parquet as pq,pyarrow.compute as pc
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';SH=R+'_shards_stock_spread_idx/';Q='/mnt/store/zpolygon/us_stocks_sip/quotes_v1/'
T='/mnt/store/zpolygon/us_stocks_sip/trades_v1/';CH=100;W=60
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
def auction(day,uni):
    f=T+f'{day:%Y}/{day:%m}/{day:%Y-%m-%d}.parquet';c=['ticker','close_auction_price','close_auction_size','close_auction_exchange']
    if not os.path.exists(f):return pd.DataFrame(columns=c)
    d0=int(pd.Timestamp(day.strftime('%Y-%m-%d')+' 15:59:59',tz='America/New_York').value);d1=int(pd.Timestamp(day.strftime('%Y-%m-%d')+' 16:30',tz='America/New_York').value)
    t=pq.read_table(f,columns=['ticker','conditions','price','size','exchange','sip_timestamp'],filters=[('ticker','in',uni),('sip_timestamp','>=',d0),('sip_timestamp','<',d1)]).to_pandas()
    t=t[t.conditions.fillna('').str.split(',').map(lambda L:'8' in L or '19' in L)]
    if t.empty:return pd.DataFrame(columns=c)
    t=t.sort_values('size').drop_duplicates('ticker',keep='last')
    return t.rename(columns={'price':'close_auction_price','size':'close_auction_size','exchange':'close_auction_exchange'})[c]
def main():
    os.makedirs(SH,exist_ok=True)
    if sys.argv[1:]==['merge']:
        d=pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(SH+'*.parquet'))],ignore_index=True)
        d['available_at']=(d.date+pd.Timedelta(days=1,hours=4)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
        o=R+'stock_spread_index_events_v1.parquet';d.to_parquet(o+'.tmp',index=False);os.replace(o+'.tmp',o);print('merged',len(d),d.ticker.nunique(),d.date.min(),d.date.max());return
    a=[x for x in sys.argv[1:] if not x.startswith('--')];sh=[x for x in sys.argv[1:] if x.startswith('--shard')]
    i,n=(map(int,sh[0].split('=')[1].split('/')) if sh else (0,1))
    ev=pd.read_parquet(R+'sp_index_changes.parquet');ev['date']=pd.to_datetime(ev.date)
    ev=pd.concat([ev[['date','added_symbol']].rename(columns={'added_symbol':'t'}),ev[['date','removed_symbol']].rename(columns={'removed_symbol':'t'})])
    ev=ev[ev.t.notna()&(ev.t.str.len()>0)&(ev.date>='2010-01-01')]
    da=pd.read_parquet(R+'stock_day_aggs_unadj.parquet',columns=['date','ticker','c','v']);da['dv']=da.c*da.v;da['date']=pd.to_datetime(da.date)
    ds=sorted(pd.Timestamp(os.path.basename(p)[:10]) for p in glob.glob(Q+'20[12]*/*/*.parquet'))
    ix=pd.DatetimeIndex(ds);ev['k']=ix.searchsorted(ev.date)
    ds=[x for x in ds if x>=pd.Timestamp('2009-09-01')]
    if a:ds=[x for x in ds if pd.Timestamp(a[0])<=x<=pd.Timestamp(a[1])]
    ds=[x for k,x in enumerate(ds) if k%n==i]
    for day in ds:
        p=SH+day.strftime('%Y-%m-%d')+'.parquet'
        if os.path.exists(p):continue
        k=ix.searchsorted(day);uni=sorted(set(ev[(ev.k>=k-W)&(ev.k<=k+W)].t))
        if not uni:continue
        try:r=one(day,da,uni)
        except OSError as e:print('SKIP_UNREADABLE',day.date(),str(e)[:80],flush=True);continue
        if r is None:continue
        dvd=da[da.date==day].set_index('ticker').dv;r['dollar_volume']=r.ticker.map(dvd)
        r=r.merge(auction(day,uni),on='ticker',how='left')
        r.to_parquet(p+'.tmp',index=False);os.replace(p+'.tmp',p);print(day.date(),len(uni),len(r),flush=True)
main()
