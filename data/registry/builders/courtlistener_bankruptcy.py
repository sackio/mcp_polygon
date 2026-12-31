"""Federal bankruptcy dockets from CourtListener (RECAP) -> refdata/courtlistener_bankruptcy_dockets_v1.parquet
(+ courtlistener_bankruptcy_debtor_ticker_map_v1.parquet). For thread-tradedesk-108 (tradedesk.ma bankruptcy leg).
MEASURED 10-29: this token is throttled to 5 req/MIN AND 50 req/HOUR (shared with the apis seat's .env) (429 'Rate limit exceeded: 5/min'), so the full FB docket
list (~millions since 2016) is out of reach. Default pass is therefore:
  ch11     /api/rest/v4/search/?type=d&q=chapter:11&filed_after=2016-01-01 (68,681 dockets at 10-29), cursor-paged
The original passes remain (dockets, bkinfo) for a token with a higher limit.
Rate: DAY_CAP pages per rolling 24h (the token allows 125/day, shared with store-data replays), one request per GAP s; 429 -> sleep Retry-After+5; HTML/5xx -> sleep 120s.
Token: COURTLISTENER_TOKEN in this repo's .env (never printed).
Usage: courtlistener_bankruptcy.py dockets | bkinfo | combine | all"""
import os,sys,json,time,glob,re,requests,pandas as pd
ROOT='/mnt/nas/data/code/forks/mcp_polygon/';R=ROOT+'data/refdata/';C=ROOT+'.cache/courtlistener_bk/'
B='https://www.courtlistener.com/api/rest/v4/';GAP=80;DAY_CAP=75;CHUNK=1  # 12-05: token now 125 req/day (measured 429); a run rarely gets 10 pages before throttling, so flush every page
OUT=R+'courtlistener_bankruptcy_dockets_v1.parquet';MAP=R+'courtlistener_bankruptcy_debtor_ticker_map_v1.parquet'
TOK=[l.split('=',1)[1].strip().strip('"') for l in open(ROOT+'.env') if l.startswith('COURTLISTENER_TOKEN=')][0]
S=requests.Session();S.headers.update({'Authorization':'Token '+TOK,'User-Agent':'courtlistener-bankruptcy/1.0'})
PASSES={'ch11':('search/',dict(type='d',q='chapter:11',filed_after='2016-01-01',order_by='dateFiled asc',page_size=100)),
        'dockets':('dockets/',dict(court__jurisdiction='FB',date_filed__gte='2016-01-01',page_size=100,
          fields='id,court_id,case_name,docket_number,date_filed,date_created,bankruptcy_information')),
        'bkinfo':('bankruptcy-information/',dict(page_size=100,fields='id,docket,chapter,date_created,date_converted,date_debtor_dismissed'))}

def get(url,params=None):
    while True:
        try:
            r=S.get(url,params=params,timeout=90)
            if r.status_code==200 and r.headers.get('content-type','').startswith('application/json'):return r.json()
            if r.status_code==429 and r.headers.get('retry-after'):print('429',r.text[:120],flush=True);time.sleep(int(r.headers['retry-after'])+5);continue
            print('http',r.status_code,'sleep 120',flush=True)
        except Exception as e:print('err',type(e).__name__,'sleep 120',flush=True)
        time.sleep(120)

def used_24h():
    """Pages fetched in the last 24h, all passes: CHUNK=1 writes one file per request. The token's 125/day is shared with store-data."""
    return sum(time.time()-os.path.getmtime(f)<86400 for f in glob.glob(C+'*/[0-9]*.parquet'))

def capped():
    n=used_24h()
    if n>=DAY_CAP:print('day cap:',n,'pages in 24h, cap',DAY_CAP,flush=True)
    return n>=DAY_CAP

def run(name):
    d=C+name+'/';os.makedirs(d,exist_ok=True);st=d+'state.json'
    s=json.load(open(st)) if os.path.exists(st) else {'next':None,'chunk':0,'done':False}
    if s['done']:print(name,'already done');return
    floor=None
    if name=='bkinfo':  # stop once below the oldest bankruptcy-information id any 2016+ docket points at
        ids=combine_ids();floor=min(ids) if ids else None;print('bkinfo floor',floor,flush=True)
    if capped():return
    path,params=PASSES[name];buf=[];pages=0
    j=get(s['next']) if s['next'] else get(B+path,params)
    while True:
        res=[{k:(json.dumps(v) if isinstance(v,(list,dict)) else v) for k,v in x.items()} for x in j['results']]
        buf+=res;pages+=1;time.sleep(GAP)
        stop=not j.get('next') or (floor and j['results'] and min(x['id'] for x in j['results'])<floor)
        if pages>=CHUNK or stop:   # 12-03: flush every CHUNK pages, not 1000 rows (search pages are 20 rows now; at GAP=80s 1000 rows outran the 55-min k8s run and nothing was ever saved)
            pd.DataFrame(buf).to_parquet(d+f"{s['chunk']:05d}.parquet",index=False)
            s['chunk']+=1;s['next']=j.get('next');s['done']=bool(stop);buf=[];pages=0
            json.dump(s,open(st+'.part','w'));os.replace(st+'.part',st)
            r0=j['results'][-1] if j['results'] else {};print(name,'chunk',s['chunk'],'last',r0.get('dateFiled') or r0.get('date_filed') or r0.get('date_created'),flush=True)
        if stop or capped():break
        j=get(j['next'])

def _bkid(u):
    m=re.search(r'/(\d+)/?$',u or '');return int(m.group(1)) if m else None

def combine_ids():
    f=sorted(glob.glob(C+'dockets/*.parquet'))
    if not f:return []
    return [x for x in pd.concat([pd.read_parquet(p,columns=['bankruptcy_information']) for p in f]).bankruptcy_information.map(_bkid) if x]

ENT=re.compile(r'\b(inc|llc|l\.l\.c|corp|corporation|co|company|holdings?|lp|l\.p|llp|ltd|limited|plc|group|partners|trust|bancorp|n\.a|s\.a|ag|gmbh)\b\.?',re.I)
SUF=re.compile(r'[,.]|\b(inc|llc|corp|corporation|co|company|holdings?|lp|llp|ltd|limited|plc|group|the|et al|debtors?|in re)\b',re.I)
def norm(s):return re.sub(r'\s+',' ',SUF.sub(' ',str(s).lower())).strip()

def combine_ch11():
    d=pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(C+'ch11/*.parquet'))],ignore_index=True)
    keep=[c for c in ['docket_id','court_id','court','caseName','docketNumber','dateFiled','dateTerminated','chapter','date_created','timestamp','suitNature','cause','pacer_case_id','docket_absolute_url'] if c in d.columns]
    d=d[keep].drop_duplicates('docket_id' if 'docket_id' in keep else keep[0])
    d=d.rename(columns={'caseName':'case_name','docketNumber':'docket_number','dateFiled':'date_filed','dateTerminated':'date_terminated'})
    d['is_entity']=d.case_name.fillna('').str.contains(ENT)
    for c in ['date_filed','date_terminated']:
        if c in d:d[c]=pd.to_datetime(d[c],errors='coerce',utc=True).dt.tz_localize(None).dt.normalize()
    if 'date_created' in d:d['date_created']=pd.to_datetime(d.date_created,utc=True,errors='coerce')
    d=d[d.date_filed>='2016-01-01'].sort_values('date_filed')  # the search returned 2 older dockets (2001, 2012)
    d.to_parquet(OUT+'.tmp',index=False);os.replace(OUT+'.tmp',OUT)
    print('wrote',len(d),d.date_filed.min(),d.date_filed.max(),'entity',int(d.is_entity.sum()))
    return d

def combine():
    dk=pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(C+'dockets/*.parquet'))],ignore_index=True).drop_duplicates('id')
    dk['bk_id']=dk.bankruptcy_information.map(_bkid).astype('Int64')
    bf=sorted(glob.glob(C+'bkinfo/*.parquet'))
    if bf:
        bi=pd.concat([pd.read_parquet(p) for p in bf],ignore_index=True).drop_duplicates('id').rename(columns={'id':'bk_id','date_created':'bk_date_created'})
        dk=dk.merge(bi[['bk_id','chapter','date_converted','date_debtor_dismissed']],on='bk_id',how='left')
    else:dk['chapter']=None
    dk['is_entity']=dk.case_name.fillna('').str.contains(ENT)
    dk['date_filed']=pd.to_datetime(dk.date_filed,errors='coerce');dk['date_created']=pd.to_datetime(dk.date_created,utc=True,errors='coerce')
    o=dk.drop(columns=['bankruptcy_information']).sort_values(['date_filed','id'])
    o.to_parquet(OUT+'.tmp',index=False);os.replace(OUT+'.tmp',OUT)
    print('wrote',len(o),o.date_filed.min(),o.date_filed.max(),'entity',int(o.is_entity.sum()),
          'with chapter',int(o.chapter.notna().sum()),'ch11',int((o.chapter.astype(str)=='11').sum()))
    ticker_map(o)

def ticker_map(o):
    # debtor -> ticker, entity cases only, exact match on normalized name
    tr=pd.read_parquet(R+'ticker_reference_us.parquet',columns=['ticker','name','type','active','cik'])
    tr=tr[tr.type.isin(['CS','ADRC','PFD'])].assign(k=lambda x:x.name.map(norm));tr=tr[tr.k.str.len()>=4]
    o=o.rename(columns={'id':'docket_id'})
    e=o[o.is_entity][[c for c in ['docket_id','case_name','date_filed','chapter'] if c in o.columns]].assign(k=lambda x:x.case_name.map(norm))
    m=e.merge(tr[['k','ticker','name','active','cik']],on='k',how='inner')
    m['confidence']=m.groupby('docket_id').ticker.transform('count').map(lambda n:'exact_norm' if n==1 else 'exact_norm_ambiguous')
    m.rename(columns={'name':'ticker_name'}).drop(columns=['k']).to_parquet(MAP,index=False)
    print('map rows',len(m),'dockets',m.docket_id.nunique())

if __name__=='__main__':
    a=sys.argv[1] if len(sys.argv)>1 else 'ch11'
    if a in('ch11',):run('ch11');d=combine_ch11();ticker_map(d)
    if a in('dockets','all'):run('dockets')
    if a in('bkinfo','all'):run('bkinfo')
    if a in('combine','all'):combine()
