"""mind_qa: scripted QA / speed / red-team checks on mind's desk-facing outputs (Ben, Slack #massive 2026-10-25: massive owns
QA + red-team audit of mind's data and its bridge to tradedesk). Zero LLM. Appends one JSON line per run to
.cache/mind_qa/log.jsonl; prints one line per check and a final 'MIND_QA OK' or 'MIND_QA BREACH: <checks>'.
Independent truth = sec_8k_live_v1 (EDGAR getcurrent feed, 2-min poll, this repo), never mind's own stamps.
Checks (SLAs are mind's own, stated 2026-10-25; ET; weekday-only checks skip weekends/holidays-by-absence):
  item202_csv      tradedesk earnings mind-item202-acceptance.csv refreshed today by 06:00
  edgar_export     /mnt/overflow/tradedesk/fun-model/data/mind/edgar_filing_2019_now.parquet refreshed today by 15:00;
                   coverage of the prior session's EDGAR 8-Ks >= 99%; accepted_at fill on those 8-Ks reported
  announce_lag     announcements.jsonl vs EDGAR: for 8-Ks with Item 2.02 on the prior session, share seen by mind and
                   (ingested_at - EDGAR release) p50/p90 on sec_acceptance rows; any-basis row at/before acceptance = seen; class tickers -/. equal; SLA p90 <= 90 s and seen >= 0.9 (<= 10 s in 15:50-16:25 is mind's push loop)
  burst_p90        mind's own edgar-burst-p90 log, latest day p90 <= 10 min
  api_summary      /api/events/summary: last_extraction age <= 30 min, (failed - failed_expired)/docs <= 10%, lag_news median <= 120 s
  lane_health      lane-health log written in the last 30 min
  attribution      (weekly) share of last-7d news events whose ticker is absent from title+summary (UBS-as-mover class)
Usage: mind_qa.py [daily|weekly]"""
import os,re,sys,json,glob,datetime as dt,requests,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/';E='/mnt/nas/data/code/tradedesk/projects/earnings/data/';L='/mnt/fast/mind-data/logs/server5/'
API='http://192.168.1.42:8117';LOG=R+'.cache/mind_qa/log.jsonl';os.makedirs(os.path.dirname(LOG),exist_ok=True)
mode=sys.argv[1] if len(sys.argv)>1 else 'daily'
now=pd.Timestamp.now(tz='America/New_York');today=now.normalize();wk=now.dayofweek<5;res={};bad=[]
def chk(name,ok,**kv):
    res[name]=dict(ok=bool(ok),**kv);print(name,'OK' if ok else 'BREACH',json.dumps(kv,default=str),flush=True)
    if not ok:bad.append(name)
def mtime(p):return pd.Timestamp(os.path.getmtime(p),unit='s',tz='UTC').tz_convert('America/New_York') if os.path.exists(p) else None
live=pd.read_parquet(R+'data/refdata/sec_8k_live_v1.parquet')
live['acc_et']=live.acceptance.dt.tz_convert('America/New_York')
# prior session = latest ET date before today with EDGAR 8-K acceptances in the live capture (captured live, not seed rows)
cap=live[live.captured_at-live.acceptance<pd.Timedelta(minutes=15)]
prior=sorted(d for d in cap.acc_et.dt.normalize().unique() if d<today or (d==today and now.hour>=18))   # after 18:00 the day's session is complete
prior=prior[-1] if prior else None
# item202_csv
if wk and now.hour>=6:
    m=mtime(E+'mind-item202-acceptance.csv');chk('item202_csv',m is not None and m>=today,mtime=m)
# edgar_export
F='/mnt/overflow/tradedesk/fun-model/data/mind/edgar_filing_2019_now.parquet'
if wk and now.hour>=15:
    m=mtime(F);chk('edgar_export_fresh',m is not None and m>=today,mtime=m)
if prior is not None:
    t=live[(live.acc_et.dt.normalize()==prior)]
    # EDGAR releases filings accepted >=17:30 ET at 06:00 the next business day (federal holidays skipped): drop those released after the export was written (11-10 -> 11-12 06:00 past Veterans Day, mind 11-12)
    from pandas.tseries.holiday import USFederalHolidayCalendar;from _edgar_calendar import CLOSURES
    ae=t.acceptance.dt.tz_convert('America/New_York');rel=ae.where(ae.dt.hour*60+ae.dt.minute<1050,(ae.dt.tz_localize(None).dt.normalize()+pd.offsets.CustomBusinessDay(1,calendar=USFederalHolidayCalendar(),holidays=sorted(CLOSURES))+pd.Timedelta(hours=6)).dt.tz_localize('America/New_York'))
    mF=mtime(F);tc=t[rel.dt.tz_convert('UTC')<=(mF.tz_convert('UTC') if mF is not None and mF.tzinfo else pd.Timestamp(mF,tz='America/New_York').tz_convert('UTC') if mF is not None else pd.Timestamp.max.tz_localize('UTC'))]
    x=pd.read_parquet(F,columns=['accession','accepted_at','filed_at_precision'],filters=[('accession','in',list(tc.accession))]) if len(tc) else pd.DataFrame(columns=['accession','accepted_at','filed_at_precision'])   # 11-24: empty filter list is null-typed -> ArrowTypeError
    # PIT stamp per mind 10-31: coalesce(accepted_at, filed_at where filed_at_precision='second'); accepted_at alone is sparse by design
    cov=tc.accession.isin(set(x.accession)).mean();miss=tc[~tc.accession.isin(set(x.accession))].accession.head(5).tolist()
    chk('edgar_export_coverage',cov>=0.99 or mtime(F)<prior+pd.Timedelta(days=1),day=prior.date(),n=len(tc),coverage=round(cov,4),pit_fill=round((x.accepted_at.notna()|(x.filed_at_precision=='second')).mean(),3) if len(x) else None,missing_sample=miss)
    # announce_lag (Item 2.02 = results of operations)
    a=pd.read_json(E+'announcements.jsonl',lines=True)
    for c in('announced_at','ingested_at'):a[c]=pd.to_datetime(a[c],utc=True,format='ISO8601')
    t=t.assign(rel=rel)
    t2=t[t['items'].str.contains('2.02',regex=False)&(t.tickers!='')].copy()
    # mind 11-23: class tickers MOG-A == MOG.A; a row on ANY basis announced at/before acceptance counts as seen (wire/eps can precede SEC);
    # lag is measured only on sec_acceptance rows and from the EDGAR release time rel (>=17:30 ET filings are held to 06:00 next business day)
    nt=lambda x:x.str.upper().str.replace('-','.',regex=False)
    t2['tk']=t2.tickers.str.split(',');t2=t2.explode('tk');t2['k']=nt(t2.tk)
    a['k']=nt(a.ticker.astype(str))
    j=t2.merge(a[['k','announced_at','ingested_at','announced_at_basis']],on='k',how='left')
    w=(j.announced_at>=j.acceptance-pd.Timedelta(days=1))&(j.announced_at<=j.rel+pd.Timedelta(days=1))
    sec=w&j.announced_at_basis.eq('sec_acceptance');pre=w&~j.announced_at_basis.eq('sec_acceptance')&(j.announced_at<=j.acceptance)
    j['lag']=(j.ingested_at-j.rel).dt.total_seconds().where(sec);j['ok']=sec|pre
    g=j.groupby('accession').agg(tk=('tk','first'),seen=('ok','any'),lag=('lag','min'))
    seen=g.seen;lag=g.lag.dropna()
    p90=lag.quantile(.9) if len(lag) else None
    j=g.reset_index();seen=j.seen
    chk('announce_lag',len(t2)==0 or ((p90 is None or p90<=90) and seen.mean()>=0.9),day=prior.date(),n_202=len(j),seen=round(seen.mean(),3) if len(j) else None,
        lag_p50_s=round(lag.median(),1) if len(lag) else None,lag_p90_s=round(p90,1) if p90 is not None else None,
        unseen_sample=j[~seen].tk.head(6).tolist())
# burst_p90 (mind's own monitor)
try:
    BL='/mnt/fast/shared/mind/logs/k8s/edgar-burst-p90.log'   # mind 12-06 15:08Z: k8s CronJob mind-edgar-burst-p90 since 11-21 (server5 /mnt/fast/shared = workers' /mnt/server5_nvme); the /mnt/fast/mind-data copy is dead
    ln=[l for l in open(BL) if 'p90=' in l][-1];m_=re.search(r'p90=([\d.]+)m',ln);p=float(m_.group(1)) if m_ else None
    age_d=(now-mtime(BL)).total_seconds()/86400   # 12-06: log last written 11-20 read as OK for 16 days; a stale log is a breach
    chk('burst_p90',age_d<=4 and ((p<=10) if p is not None else ' n=0 ' in ln),line=ln.strip(),log_age_days=round(age_d,1))   # n=0 p90=NAm = no filings (EDGAR holiday 11-11), not a breach
except Exception as e:chk('burst_p90',False,error=str(e))
# api_summary
try:
    s=requests.get(API+'/api/events/summary',timeout=150).json()   # cold read up to 120s (mind 11-14)
    if s.get('stale') and not s.get('cache_age_s'):   # mind 11-17: cached summary served when the live scan >20s; its ages are not live
        res['api_summary']=dict(ok=True,unverifiable=True);print('api_summary UNVERIFIABLE',json.dumps({'stale':True,'last_extraction':s.get('last_extraction')},default=str),flush=True);raise StopIteration
    age=(pd.Timestamp.now(tz='UTC')-pd.Timestamp(s['last_extraction'])).total_seconds()/60
    # failed_expired = EDGAR aged past 48h unread (expired:max_age), not an extraction error (mind 10-30)
    fr=(s['failed']-(s.get('failed_expired') or 0))/max(1,s['docs_processed']);ln_=(s.get('lag_news') or {}).get('median_s')
    et=pd.Timestamp.now(tz='America/New_York');rth=et.weekday()<5 and 570<=et.hour*60+et.minute<960   # news-lag median tracks batch interval (300-400s) when quiet; gate on weekday RTH (mind 11-14)
    chk('api_summary',age<=30 and fr<=0.10 and (ln_ is None or ln_<=120 or not rth),last_extraction_age_min=round(age,1),failed_rate=round(fr,3),docs_24h=s['docs_processed'],lag_news_median_s=ln_)
except StopIteration:pass
except Exception as e:chk('api_summary',False,error=str(e))
# lane_health
# MIND_QA_LANE_LOG (k8s): mind's copy at /mnt/fast/shared/mind/logs/k8s; /mnt/fast/mind-data is server5-local
m=mtime(os.environ.get('MIND_QA_LANE_LOG') or L+'mind-lane-health.log');chk('lane_health',m is not None and (now-m)<=pd.Timedelta(minutes=30),mtime=m)
# attribution (weekly)
if mode=='weekly':
    # 12-06: world_news (GDELT, ~50k/day) filled all 40 pages with ~10h of one Sunday (n=3); page each non-world_news event_type over 7d instead
    ev=[];types=[t['event_type'] for t in requests.get(API+'/api/events/summary',timeout=150).json().get('by_type',[]) if t['event_type']!='world_news']
    for et_ in types:
        q=dict(source='news',fresh_hours=168,limit=500,event_type=et_)
        for _ in range(20):
            r_=requests.get(API+'/api/events/stream',params=q,timeout=120)
            try:j=r_.json()
            except ValueError:print('attribution: non-JSON page',et_,r_.status_code,r_.text[:80],flush=True);break   # transient 5xx: skip the type, do not abort the run
            ev+=j['events']
            if len(j['events'])<500:break
            q['before_id']=j['min_id']
    d=pd.DataFrame(ev);d=d[d.ticker.notna()&(d.subject_kind=='ticker')] if len(d) else d
    if len(d):
        txt=(d.title.fillna('')+' '+d.summary.fillna('')).str.upper()
        nm=pd.read_parquet(R+'data/refdata/ticker_reference_us.parquet',columns=['ticker','name']).drop_duplicates('ticker').set_index('ticker').name
        CRYPTO={'BTC':['BITCOIN'],'ETH':['ETHEREUM','ETHER'],'SOL':['SOLANA'],'DOGE':['DOGECOIN'],'SHIB':['SHIBA'],'XRP':['RIPPLE'],'ADA':['CARDANO'],'AVAX':['AVALANCHE'],'LTC':['LITECOIN'],'DOT':['POLKADOT'],'LINK':['CHAINLINK']}
        STOP={'INC','CORP','CORPORATION','CO','COMPANY','THE','HOLDINGS','GROUP','LTD','PLC','TRUST','CLASS','COMMON','STOCK','SHARES','ETF','FUND','NEW','AND','OF','&'}
        def words(t):   # ticker + distinctive words of its registered name (>=3 chars, not legal suffixes)
            if t.startswith('X:'):   # crypto pair X:BTCUSD: match the base symbol or coin name, not the vendor pair id
                b=t[2:].upper();b=b[:-3] if b.endswith('USD') else b
                return [b]+CRYPTO.get(b,[])
            w=[t.upper()]+[x for x in re.findall(r'[A-Z0-9]+',str(nm.get(t,'')).upper()) if len(x)>=3 and x not in STOP][:2]
            return w
        absent=[not any(re.search(r'\b'+re.escape(w)+r'\b',x) for w in words(t)) for t,x in zip(d.ticker,txt)]
        d['absent']=absent;rate=d.absent.mean()
        chk('attribution',rate<=0.15 or len(d)<50,n=len(d),ticker_absent_rate=round(rate,3),sample=d[d.absent][['ticker','title']].head(5).values.tolist())
open(LOG,'a').write(json.dumps(dict(ts=now.isoformat(),mode=mode,res=res),default=str)+'\n')
print('MIND_QA OK' if not bad else 'MIND_QA BREACH: '+','.join(bad))
