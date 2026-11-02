"""US enforcement actions via apis us-enforcement-actions -> refdata/enforcement_actions.parquet (+ enforcement_respondent_ticker_map.parquet).
Sources: SEC litigation releases / admin proceedings / trading suspensions (deep history), DOJ press releases, CFTC/CFPB/FTC (RECENT ITEMS ONLY - no backfill,
history for those starts at first capture). Cols: key (agency|releaseNumber or url), agency, component, actionType, date, available_at, title, respondents (';'-joined),
releaseNumber, fileNumber, url, summary, largestDollarAmountUsd, topics, first_seen (UTC capture time of the row; rows loaded in the 2026-10-15 backfill carry
first_seen=2026-10-15 even if older).
PIT: source gives a DATE only, no time -> available_at = date 23:59 America/New_York (INFERRED, conservative). Append-only: existing keys are never overwritten; content changes are
logged in enforcement_actions_changes.parquet.
Ticker map: respondent name -> CURRENT issuer (ticker_reference_us active CS/ADR*) via the sponsor_ticker_map normaliser: exact_norm=high, issuer-name prefix=medium/low, alias list reused.
SURVIVORSHIP: current issuer list only; delisted/renamed issuers, individuals and private firms do not map; no fuzzy matching. Auth header read in place from apis .env.secret."""
import os,re,requests,pandas as pd,time,json
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
S=open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()
K=re.search(r'=\s*(\S+)',S).group(1) if '=' in S else S.strip()
H={'X-RapidAPI-Proxy-Secret':K,'Content-Type':'application/json'}
def pull(a,b,ag=None):
    body={'dateFrom':a,'dateTo':b,'maxPages':300}
    if ag:body['agencies']=[ag]
    for k in range(4):
        try:
            r=requests.post('http://192.168.1.168:8091/us-enforcement-actions/run',headers=H,json=body,timeout=280)
            if r.status_code==200:
                j=r.json()
                if j.get('truncated'):
                    ta,tb=pd.Timestamp(a),pd.Timestamp(b)
                    if (tb-ta).days>1:
                        mid=ta+(tb-ta)/2;return pull(a,str(mid.date()),ag)+pull(str((mid+pd.Timedelta(days=1)).date()),b,ag)
                    print('TRUNCATED single day',a,ag)
                return j.get('items',[])
        except Exception:pass
        time.sleep(3*(k+1))
    print('FAIL',a,b,ag);return []
P=R+'enforcement_actions.parquet';today=pd.Timestamp.today().normalize()
old=pd.read_parquet(P) if os.path.exists(P) else None
rows=[]
if old is None:
    for ag in('SEC','DOJ','CFTC','CFPB','FTC'):
        for y in range(2005,today.year+1):rows+=pull(f'{y}-01-01',f'{y}-12-31',ag)
else:
    for ag in('SEC','DOJ','CFTC','CFPB','FTC'):rows+=pull(str((today-pd.Timedelta(days=45)).date()),str(today.date()),ag)
d=pd.DataFrame(rows)
for c in('component','summary','releaseNumber','fileNumber','topics','largestDollarAmountUsd'):
    if c not in d:d[c]=None
for c in('topics','respondents'):
    d[c]=d[c].map(lambda v:';'.join(map(str,v)) if isinstance(v,list) else v)
d['key']=d.agency.astype(str)+'|'+d.releaseNumber.fillna(d.url).astype(str)
d=d.drop_duplicates('key');d['date']=pd.to_datetime(d.date)
d['available_at']=(d.date+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
d['first_seen']=pd.Timestamp.now('UTC');d['largestDollarAmountUsd']=pd.to_numeric(d.largestDollarAmountUsd,errors='coerce')
cols=['key','agency','component','actionType','date','available_at','title','respondents','releaseNumber','fileNumber','url','summary','largestDollarAmountUsd','topics','first_seen']
d=d[cols]
if old is not None:
    ex=old.set_index('key');j=d[d.key.isin(ex.index)]
    ch=j[[ (str(r.title),str(r.summary),str(r.respondents))!=(str(ex.loc[r.key,'title']),str(ex.loc[r.key,'summary']),str(ex.loc[r.key,'respondents'])) for r in j.itertuples()]]
    if len(ch):
        cp=R+'enforcement_actions_changes.parquet';ch=ch.assign(captured_at=pd.Timestamp.now('UTC'))
        if os.path.exists(cp):ch=pd.concat([pd.read_parquet(cp),ch],ignore_index=True)
        ch.to_parquet(cp,index=False)
    d=pd.concat([old,d[~d.key.isin(ex.index)]],ignore_index=True)
d=d.sort_values(['date','key']).reset_index(drop=True);d.to_parquet(P+'.part',index=False);os.replace(P+'.part',P)
# respondent -> ticker map
STOP=set('INC INCORPORATED CORP CORPORATION CO COMPANY LTD LIMITED PLC LLC LP LLP HOLDINGS HOLDING GROUP SA NV AG SE THE CLASS COMMON STOCK ORDINARY SHARES SHARE ADS ADR DEPOSITARY NEW DE CV SAB OF'.split())
def norm(s):
    s=str(s).upper().replace('&',' AND ');s=re.sub(r"[^A-Z0-9 ]"," ",s)
    return ' '.join(w for w in s.split() if w not in STOP and w not in('A','B','C'))
iss=pd.read_parquet(R+'ticker_reference_us.parquet');iss=iss[iss.active&iss.type.isin(['CS','ADRC','ADRP','ADRR'])&iss.name.notna()].copy()
iss['n']=iss.name.map(norm);iss=iss[iss.n.str.len()>=3];idx={n:g for n,g in iss.groupby('n')}
names=pd.Series([x.strip() for v in d.respondents.dropna() for x in v.split(';') if x.strip()]).drop_duplicates()
out=[]
for nm in names:
    n=norm(nm)
    if len(n)<3:continue
    if n in idx:g,mt,cf=idx[n],'exact_norm','high'
    else:
        g=None;t=n.split()
        for k in range(len(t)-1,0,-1):
            p=' '.join(t[:k])
            if p in idx and len(p)>=5:g=idx[p];mt,cf='respondent_startswith_issuer','low' if k==1 else 'medium';break
        if g is None:continue
    for r in g.itertuples(index=False):out.append((nm,n,r.ticker,r.cik,r.name,mt,cf,len(g)))
m=pd.DataFrame(out,columns=['respondent','name_norm','ticker','cik','issuer_name','match_type','confidence','n_candidates']);m['matched_on']=today
m.to_parquet(R+'enforcement_respondent_ticker_map.parquet',index=False)
print(len(d),d.groupby('agency').date.agg(['count','min','max']).to_dict('index'),'map',len(m),m.confidence.value_counts().to_dict())
