#!/usr/bin/env python3
"""Alpha Vantage EARNINGS_CALL_TRANSCRIPT -> raw JSON (refdata/_av_transcripts_raw/<report year>.jsonl.gz, one line per call)
and per-(ticker, quarter) tone features (refdata/av_transcript_features.parquet). Requested by thread-tradedesk-5 (fun-model), 2026-10-23.
Targets = Benzinga earnings events (benzinga_earnings_full: ticker, fiscal_year, fiscal_period, report date <= today); AV's `quarter`
is the FISCAL quarter (verified NVDA 2026Q1 = "first quarter fiscal 2026"), so each event maps to exactly one call.
Universe = PIT rank by trailing-60d median dollar volume through report date - 1 (stock_day_aggs_unadj).
Roles from AV's normalised title: 'Operator' / contains 'Analyst' / else management. Prepared remarks = management turns before the first
analyst turn; mgmt Q&A = management turns after it. Usage: av_transcripts.py pull --since 2019-01-01 --top 1500 | build
Key: ALPHAVANTAGE_API_KEY in this repo's .env (premium, 75/min; Ben 2026-10-23)."""
import os,re,sys,json,gzip,time,datetime as dt,requests,numpy as np,pandas as pd,pyarrow.parquet as pq
R='/mnt/nas/data/code/forks/mcp_polygon/';D=R+'data/refdata/';RAW=D+'_av_transcripts_raw/';os.makedirs(RAW,exist_ok=True)
KEY=re.search(r'^ALPHAVANTAGE_API_KEY=(\S+)',open(R+'.env').read(),re.M).group(1)
PER_MIN=70   # plan is 75/min; leave headroom for the alphavantage MCP's own calls on the same key
def done():
    s=set()
    for f in os.listdir(RAW):
        if f.endswith('.jsonl.gz'):
            with gzip.open(RAW+f,'rt') as g:
                for l in g:
                    try: r=json.loads(l);s.add((r['ticker'],r['quarter']))
                    except Exception: pass   # torn last line of a killed run: refetched
    return s
def targets(since,top):
    e=pd.read_parquet(D+'benzinga_earnings_full.parquet',columns=['ticker','date','fiscal_year','fiscal_period','last_updated'])
    e=e[e.fiscal_period.isin(['Q1','Q2','Q3','Q4'])&e.fiscal_year.notna()]
    e['date']=pd.to_datetime(e.date,errors='coerce');e=e[(e.date>=since)&(e.date<=pd.Timestamp.today().normalize())]
    e['quarter']=e.fiscal_year.astype(int).astype(str)+e.fiscal_period
    e=e.sort_values('last_updated').drop_duplicates(['ticker','quarter'],keep='last')
    s=pq.read_table(D+'stock_day_aggs_unadj.parquet',columns=['date','ticker','c','v'],filters=[('date','>=',str((pd.Timestamp(since)-pd.Timedelta(days=120)).date()))]).to_pandas()   # date is a string column
    s['date']=pd.to_datetime(s.date);s['dv']=s.c*s.v
    rk=s.pivot_table(index='date',columns='ticker',values='dv').sort_index().rolling(60,min_periods=40).median().shift(1).rank(axis=1,ascending=False)
    rk=rk.stack().rename('rank').reset_index().sort_values('date')
    e=pd.merge_asof(e.sort_values('date'),rk,on='date',by='ticker',direction='backward')
    return e[e['rank']<=top].sort_values(['date','rank'])
def pull(since,top):
    t=targets(since,top);have=done();t=t[[ (a,b) not in have for a,b in zip(t.ticker,t.quarter)]]
    print('todo',len(t),'already',len(have),flush=True);gap=60.0/PER_MIN;n=0;last=0.0
    for r in t.itertuples():
        for k in range(8):
            time.sleep(max(0,gap-(time.time()-last)));last=time.time()
            try: j=requests.get('https://www.alphavantage.co/query',params=dict(function='EARNINGS_CALL_TRANSCRIPT',symbol=r.ticker,quarter=r.quarter,apikey=KEY),timeout=60).json()
            except Exception as x: j={'_error':str(x)[:200]}
            if 'Information' in j or 'Note' in j or '_error' in j: time.sleep(10*(k+1));continue   # throttle/transient: retry, never record as done
            break
        else: print('gave up',r.ticker,r.quarter,str(j)[:200],flush=True);continue
        rec=dict(ticker=r.ticker,quarter=r.quarter,report_date=str(r.date.date()),dv_rank=int(r.rank),fetched_at=dt.datetime.utcnow().isoformat()+'Z',response=j)
        with gzip.open(RAW+f'{r.date.year}.jsonl.gz','at') as g: g.write(json.dumps(rec)+'\n')
        n+=1
        if n%500==0: print('pulled',n,r.date.date(),flush=True)
    print('pull done',n,flush=True)
def feats(tr):
    rows=[]
    for x in tr:
        ti=str(x.get('title') or '');role='operator' if ti.strip().lower()=='operator' else ('analyst' if 'analyst' in ti.lower() else 'mgmt')
        try: s=float(x.get('sentiment'))
        except Exception: s=np.nan
        rows.append((role,s,len(str(x.get('content') or '').split())))
    u=pd.DataFrame(rows,columns=['role','s','w'])
    if u.empty: return {}
    ia=np.flatnonzero(u.role.values=='analyst');qa0=ia[0] if len(ia) else len(u)
    u['grp']=np.where(u.role=='analyst','analyst',np.where(u.role=='mgmt',np.where(np.arange(len(u))<qa0,'mgmt_prepared','mgmt_qa'),'operator'))
    o={'n_utt':len(u),'n_analyst_utt':int((u.role=='analyst').sum()),'mgmt_words':int(u.w[u.role=='mgmt'].sum()),'has_qa':bool(len(ia))}
    for g,m in (('mgmt_prepared',u.grp=='mgmt_prepared'),('mgmt_qa',u.grp=='mgmt_qa'),('analyst',u.grp=='analyst'),('all',u.role!='operator')):
        o[f'sent_{g}_mean']=u.s[m].mean();o[f'sent_{g}_std']=u.s[m].std();o[f'n_{g}']=int(m.sum())
    return o
def build():
    out=[]
    for f in sorted(os.listdir(RAW)):
        if not f.endswith('.jsonl.gz'):continue
        with gzip.open(RAW+f,'rt') as g:
            for l in g:
                try: r=json.loads(l)
                except Exception: continue
                tr=r['response'].get('transcript') or []
                out.append(dict(ticker=r['ticker'],quarter=r['quarter'],report_date=r['report_date'],dv_rank=r['dv_rank'],fetched_at=r['fetched_at'],has_transcript=bool(tr),**feats(tr)))
    d=pd.DataFrame(out);d['report_date']=pd.to_datetime(d.report_date);d['fetched_at']=pd.to_datetime(d.fetched_at)
    d=d.sort_values('fetched_at').drop_duplicates(['ticker','quarter'],keep='last').sort_values(['report_date','ticker']).reset_index(drop=True)
    p=D+'av_transcript_features.parquet';d.to_parquet(p+'.part',index=False);os.replace(p+'.part',p)
    print('features',len(d),'with transcript',int(d.has_transcript.sum()),d.report_date.min().date(),d.report_date.max().date())
if __name__=='__main__':
    a=sys.argv[1:]
    if a[:1]==['pull']:
        since=a[a.index('--since')+1] if '--since' in a else '2019-01-01';top=int(a[a.index('--top')+1]) if '--top' in a else 1500
        pull(since,top)
    elif a[:1]==['build']: build()
    else: print(__doc__)
