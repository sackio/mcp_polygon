"""Political polls (Wikipedia poll tables via the apis political-polls endpoint) -> refdata/political_polls_v1.parquet.
Source: POST http://192.168.1.168:8091/political-polls/run {"output":"polls","dateFrom":"2000-01-01","offset":N}, 500 rows/page,
~25 s/page, paged until truncated=false. Header X-RapidAPI-Proxy-Secret = RAPIDAPI_PROXY_SECRET from apis/.env (never printed).
Every source field is kept (results = JSON string of [{candidate,party,pct}]). Added:
  key            race|pollster|startDate|endDate|matchup|population
  first_seen_at  UTC time of the first pull that saw the key; kept stable across pulls
  backfill       True for keys first seen on the initial 2026-10-29 pull (we did not observe their release)
  available_at   backfill: releaseDate 23:59 America/New_York; observed: max(that, first_seen_at)
Usage: political_polls.py   (full re-pull, merge on key; nightly host cron)."""
import os,json,time,requests,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';OUT=R+'political_polls_v1.parquet'
URL='http://192.168.1.168:8091/political-polls/run'
SEC=[l.split('=',1)[1].strip().strip('"') for l in open('/mnt/nas/data/code/apis/.env') if l.startswith('RAPIDAPI_PROXY_SECRET=')][0]
KEY=['race','pollster','startDate','endDate','matchup','population']

def pull():
    rows,off=[],0
    while True:
        for a in range(5):
            try:
                r=requests.post(URL,headers={'X-RapidAPI-Proxy-Secret':SEC},json={"output":"polls","dateFrom":"2000-01-01","offset":off},timeout=300)
                if r.status_code==200:break
                print('http',r.status_code,flush=True)
            except Exception as e:print('err',type(e).__name__,flush=True)
            time.sleep(60)
        else:raise SystemExit('pull failed at offset %d'%off)
        j=r.json();rows+=j['items'];print('offset',off,len(j['items']),flush=True)
        if not j.get('truncated') or not j['items']:break
        off+=len(j['items'])
    return rows

def main():
    now=pd.Timestamp.now(tz='UTC').floor('s')
    d=pd.DataFrame(pull())
    for c in d.columns:
        if d[c].map(lambda v:isinstance(v,(list,dict))).any():d[c]=d[c].map(lambda v:json.dumps(v) if isinstance(v,(list,dict)) else v)
    d['key']=d[KEY].astype(str).agg('|'.join,axis=1)
    d=d.drop_duplicates('key',keep='first')
    if os.path.exists(OUT):
        old=pd.read_parquet(OUT,columns=['key','first_seen_at','backfill'])
        d=d.merge(old,on='key',how='left')
        new=d.first_seen_at.isna();d.loc[new,'first_seen_at']=now;d.loc[new,'backfill']=False
    else:
        d['first_seen_at']=now;d['backfill']=True
    d['backfill']=d['backfill'].astype(bool)
    d['first_seen_at']=pd.to_datetime(d.first_seen_at,utc=True)  # merge leaves object dtype (Timestamp + NaN): max() raised TypeError 10-30..11-02
    rel=pd.to_datetime(d.releaseDate,errors='coerce')
    eod=(rel+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    d['available_at']=eod.where(d['backfill'],pd.concat([eod,d.first_seen_at],axis=1).max(axis=1))
    d.to_parquet(OUT+'.tmp',index=False);os.replace(OUT+'.tmp',OUT)
    print('wrote',len(d),'races',d.race.nunique(),'release',rel.min().date(),rel.max().date(),'new',int((~d['backfill']&(d.first_seen_at==now)).sum()))

if __name__=='__main__':main()
