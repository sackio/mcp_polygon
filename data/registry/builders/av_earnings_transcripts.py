"""Alpha Vantage EARNINGS_CALL_TRANSCRIPT for S&P 500 names (current + any added/removed 2015+), fiscal quarters 2015Q1..latest -> 
refdata/_stage/av_transcripts/raw.jsonl (one line per (symbol, quarter): status ok|empty, captured_at, transcript[]) and refdata/av_earnings_call_turns.parquet
(one row per speaker turn: symbol, quarter, turn_idx, speaker, title, content, sentiment, call_date, call_time, call_ts_et_basis, captured_at).
Key is mind's ALPHAVANTAGE_API_KEY (/mnt/nas/data/code/mind/.env, read in place). Pace 1 call / 2.5 s (AV burst limit ~1/s); resumable; nice. Retries on the 'Information' throttle reply.
call_date/call_time join benzinga_earnings_full on (ticker, fiscal_year, fiscal_period) [AV 'quarter' is the FISCAL quarter]; if no match they are null.
PIT: AV gives NO publish timestamp for transcripts. captured_at is the only knowable-by time; for backtests treat a transcript as available the day after call_date at the earliest (INFERRED).
Usage: python3 av_earnings_transcripts.py [fetch|build] [max_calls]"""
import os,re,sys,json,time,requests,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';ST=R+'_stage/av_transcripts/';RAW=ST+'raw.jsonl';OUT=R+'av_earnings_call_turns.parquet'
K=re.search(r'^ALPHAVANTAGE_API_KEY=(\S+)',open('/mnt/nas/data/code/mind/.env').read(),re.M).group(1).strip('"\'')
mode=sys.argv[1] if len(sys.argv)>1 else 'fetch';cap=int(sys.argv[2]) if len(sys.argv)>2 else 10**9
def symbols():
    c=pd.read_parquet(R+'sp_index_constituents.parquet');c=c[c.index_code=='sp500']
    s=set(c[c.asof_date==c.asof_date.max()].symbol)
    ch=pd.read_parquet(R+'sp_index_changes.parquet');ch=ch[(ch.index_code.astype(str).str.contains('500'))&(pd.to_datetime(ch.date)>='2015-01-01')]
    s|=set(ch.added_symbol.dropna())|set(ch.removed_symbol.dropna())
    return sorted(x for x in s if isinstance(x,str) and x.strip())
def quarters():
    t=pd.Timestamp.today();last=(t.year,(t.month-1)//3+1);q=[]
    for y in range(2015,last[0]+1):
        for i in range(1,5):
            if (y,i)<=last:q.append(f'{y}Q{i}')
    return q
if mode=='fetch':
    os.makedirs(ST,exist_ok=True);done=set()
    if os.path.exists(RAW):
        for l in open(RAW):
            try:j=json.loads(l);done.add((j['symbol'],j['quarter']))
            except Exception:pass
    n=0;f=open(RAW,'a')
    for s in symbols():
        for q in quarters():
            if (s,q) in done:continue
            if n>=cap:print('cap reached',n);sys.exit()
            for k in range(6):
                time.sleep(2.5)
                try:r=requests.get('https://www.alphavantage.co/query',params={'function':'EARNINGS_CALL_TRANSCRIPT','symbol':s,'quarter':q,'apikey':K},timeout=60);j=r.json()
                except Exception:time.sleep(10);continue
                if 'Information' in j or 'Note' in j:
                    if 'rate limit' in str(j).lower() and 'per day' in str(j).lower():print('DAILY LIMIT',str(j)[:200]);sys.exit(2)
                    time.sleep(8*(k+1));continue
                break
            else:print('FAIL',s,q);continue
            tr=j.get('transcript') or []
            f.write(json.dumps(dict(symbol=s,quarter=q,status='ok' if tr else 'empty',captured_at=pd.Timestamp.now('UTC').isoformat(),transcript=tr))+'\n');f.flush();n+=1
            if n%200==0:print('calls',n,s,q,flush=True)
    print('fetch done',n)
else:
    rows=[]
    for l in open(RAW):
        j=json.loads(l)
        for i,t in enumerate(j['transcript']):rows.append(dict(symbol=j['symbol'],quarter=j['quarter'],turn_idx=i,speaker=t.get('speaker'),title=t.get('title'),content=t.get('content'),sentiment=t.get('sentiment'),captured_at=j['captured_at']))
    d=pd.DataFrame(rows);d['captured_at']=pd.to_datetime(d.captured_at)
    b=pd.read_parquet(R+'benzinga_earnings_full.parquet',columns=['ticker','fiscal_year','fiscal_period','date','time','date_status']);b=b[b.date_status!='projected'] if 'date_status' in b else b
    b['quarter']=b.fiscal_year.astype('Int64').astype(str)+b.fiscal_period.astype(str).str.upper().str.replace('Q','Q',regex=False)
    b=b.sort_values('date').drop_duplicates(['ticker','quarter'],keep='last').rename(columns={'ticker':'symbol','date':'call_date','time':'call_time'})[['symbol','quarter','call_date','call_time']]
    d=d.merge(b,on=['symbol','quarter'],how='left');d['call_ts_et_basis']='benzinga_earnings_full date/time (call time approximate; transcript publish time unknown)'
    d.to_parquet(OUT+'.part',index=False);os.replace(OUT+'.part',OUT);print('turns',len(d),'calls',d.groupby(['symbol','quarter']).ngroups,'call_date null',d.call_date.isna().mean().round(3))
