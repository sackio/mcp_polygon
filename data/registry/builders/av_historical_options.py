"""av_historical_options: Alpha Vantage HISTORICAL_OPTIONS (full EOD chain with IV/greeks/OI per underlying per date) for the
PIT top-N underlyings by trailing-60d median dollar volume (stock_day_aggs_unadj, ranked on data through D-1, same rule as
options_day_top500). Output /mnt/overflow/massive/av_historical_options/<mode>/YYYY/YYYY-MM-DD.parquet, one file per date,
written once every symbol for that date is fetched (resume = skip dates with a file; a killed run loses at most one date).
Columns: AV's own (contractID, symbol, expiration, strike, type, last, mark, bid, bid_size, ask, ask_size, volume,
open_interest, date, implied_volatility, delta, gamma, theta, vega, rho) + dv_rank. Symbols AV has no chain for are absent.
Trap: AV '-' placeholders are NaN after coercion. Trap: deep-ITM rows carry placeholder IV 0.01488 / delta +-1 (AV fill, not a quote-implied IV): filter before any skew work.
Usage: av_historical_options.py daily  2019-01-02 [END] [TOP=500]   every session, newest date first
       av_historical_options.py weekly 2008-01-02 2018-12-31 [TOP]  last session of each week
Key: ALPHAVANTAGE_API_KEY in this repo's .env (premium 75/min to 2026-11-21); shares the key with av_transcripts, never run both."""
import os,re,sys,io,time,requests,pandas as pd,pyarrow.parquet as pq
R='/mnt/nas/data/code/forks/mcp_polygon/';D=R+'data/refdata/';OUT='/mnt/overflow/massive/av_historical_options/'
OUT=os.environ.get('AVHO_OUT',OUT)   # test runs write elsewhere
KEY=re.search(r'^ALPHAVANTAGE_API_KEY=(\S+)',open(R+'.env').read(),re.M).group(1)
PER_MIN=70   # plan is 75/min; headroom for the alphavantage MCP and the earnings-calendar job on the same key
mode,since=sys.argv[1],sys.argv[2];end=sys.argv[3] if len(sys.argv)>3 else str(pd.Timestamp.today().date()-pd.Timedelta(days=1))
TOP=int(sys.argv[4]) if len(sys.argv)>4 else 500
s=pq.read_table(D+'stock_day_aggs_unadj.parquet',columns=['date','ticker','c','v'],filters=[('date','>=',str((pd.Timestamp(since)-pd.Timedelta(days=120)).date())),('date','<=',end)]).to_pandas()
s['dv']=s.c*s.v
rk=s.pivot_table(index='date',columns='ticker',values='dv').sort_index().rolling(60,min_periods=40).median().shift(1).rank(axis=1,ascending=False)
del s
dates=[d for d in rk.index if since<=d<=end]
if mode=='weekly':dates=list(pd.Series(dates,index=pd.to_datetime(dates)).groupby(pd.Grouper(freq='W-FRI')).last().dropna())
dates=sorted(dates,reverse=True)
gap=60.0/PER_MIN;last=0.0
def get(sym,d):
    global last
    for k in range(8):
        time.sleep(max(0,gap-(time.time()-last)));last=time.time()
        try:t=requests.get('https://www.alphavantage.co/query',params=dict(function='HISTORICAL_OPTIONS',symbol=sym,date=d,datatype='csv',apikey=KEY),timeout=60).text
        except Exception as e:print('ERR',sym,d,e,flush=True);time.sleep(10*(k+1));continue
        if t.lstrip().startswith('{'):
            if 'Information' in t or 'Note' in t:time.sleep(10*(k+1));continue   # throttle: retry, never record
            return None   # AV error/no data for this symbol
        try:x=pd.read_csv(io.StringIO(t),dtype={'contractID':str,'symbol':str,'type':str,'expiration':str,'date':str})
        except pd.errors.ParserError:print('BADCSV',sym,d,repr(t[:300]),flush=True);time.sleep(10*(k+1));continue   # non-CSV text body killed the job 2026-11-01; retry, then GAVEUP
        if 'contractID' not in x.columns:print('BADCSV',sym,d,repr(t[:300]),flush=True);time.sleep(10*(k+1));continue
        for c in x.columns.difference(['contractID','symbol','type','expiration','date']):x[c]=pd.to_numeric(x[c],errors='coerce')   # AV writes '-' for missing numbers
        return x if len(x) else None
    print('GAVEUP',sym,d,flush=True);return None
print(mode,'dates',len(dates),dates[0] if dates else None,'..',dates[-1] if dates else None,'top',TOP,flush=True)
for d in dates:
    f=f'{OUT}{mode}/{d[:4]}/{d}.parquet'
    if os.path.exists(f):continue
    r=rk.loc[d];r=r[r<=TOP].sort_values();parts=[];miss=0
    for sym,v in r.items():
        x=get(sym,d)
        if x is None:miss+=1;continue
        x['dv_rank']=int(v);parts.append(x)
    if not parts:print('EMPTY',d,flush=True);continue
    os.makedirs(os.path.dirname(f),exist_ok=True)
    pd.concat(parts,ignore_index=True).to_parquet(f+'.part',index=False);os.replace(f+'.part',f)
    print('wrote',d,len(parts),'syms',sum(map(len,parts)),'rows miss',miss,time.strftime('%H:%M'),flush=True)
print('DONE',mode,flush=True)
