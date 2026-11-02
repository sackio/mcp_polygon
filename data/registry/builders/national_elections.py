"""national_elections_v1: national general-election dates 2000+ (thread-tradedesk-17 fl-elect-r4: 5 sessions before each vote on the country ETF).
Sources: ParlGov view_election.csv (parliament elections, EU/OECD incl UK JP DE CA AU FR IT ES NL SE IL TR NZ CH NO), and the
`election_date` infobox of English Wikipedia's "<year> <Adj> <type> election" pages (presidential + KR TW BR MX IN ZA and the rest of LATAM/Asia).
election_date = FIRST voting day (first round / first phase); last_round_date = final round or last phase where the infobox gives one.
scheduled_or_snap is a HEURISTIC: 'snap' if the gap since that country+type's previous election < 0.85x its median gap, 'scheduled' if
>= 0.95x, else 'unsure' (the first election per series is 'unsure'). No announced_date (no structured source; desk accepted 2026-11-01).
held=False rows are future, already-scheduled votes. Usage: national_elections.py"""
import requests,re,io,os,time,pandas as pd,numpy as np
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/national_elections_v1.parquet';H={'User-Agent':'ben@sack.io research'}
pg=pd.read_csv(io.StringIO(requests.get('https://www.parlgov.org/data/parlgov-development_csv-utf-8/view_election.csv',headers=H,timeout=120).text))
pg=pg[(pg.election_type=='parliament')&(pg.election_date>='2000')].drop_duplicates('election_id')
a=pd.DataFrame(dict(country=pg.country_name,election_date=pg.election_date,last_round_date=None,election_type='legislative',source='parlgov:'+pg.election_id.astype(str)))
S=[('South Korea','South Korean presidential election','presidential'),('South Korea','South Korean legislative election','legislative'),
   ('Taiwan','Taiwanese presidential election','presidential'),('Taiwan','Taiwanese legislative election','legislative'),
   ('Brazil','Brazilian general election','presidential'),('Mexico','Mexican general election','presidential'),
   ('India','Indian general election','legislative'),('South Africa','South African general election','legislative'),
   ('France','French presidential election','presidential'),('Philippines','Philippine presidential election','presidential'),
   ('Indonesia','Indonesian presidential election','presidential'),('Chile','Chilean presidential election','presidential'),
   ('Poland','Polish presidential election','presidential'),('Turkey','Turkish presidential election','presidential'),
   ('Colombia','Colombian presidential election','presidential'),('Peru','Peruvian general election','presidential'),
   ('Argentina','Argentine general election','presidential'),('Malaysia','Malaysian general election','legislative'),
   ('Thailand','Thai general election','legislative'),('Singapore','Singaporean general election','legislative')]
# ParlGov lags (UK ends 2019, JP 2021, ...): the same countries from Wikipedia too; a Wikipedia row within 21d of a ParlGov row is dropped
S+=[(c,s,'legislative') for c,s in [('United Kingdom','United Kingdom general election'),('Japan','Japanese general election'),('Germany','German federal election'),
   ('Canada','Canadian federal election'),('Australia','Australian federal election'),('France','French legislative election'),('Italy','Italian general election'),
   ('Spain','Spanish general election'),('Netherlands','Dutch general election'),('Sweden','Swedish general election'),('Israel','Israeli legislative election'),
   ('Belgium','Belgian federal election'),('Austria','Austrian legislative election'),('Poland','Polish parliamentary election'),('Switzerland','Swiss federal election'),
   ('Ireland','Irish general election'),('New Zealand','New Zealand general election'),('Norway','Norwegian parliamentary election'),('Denmark','Danish general election'),
   ('Finland','Finnish parliamentary election'),('Portugal','Portuguese legislative election'),('Greece','Greek parliamentary election'),('Turkey','Turkish parliamentary election'),
   ('Hungary','Hungarian parliamentary election'),('Czech Republic','Czech parliamentary election')]]
FIX={'wikipedia:2004 Indian general election':('2004-04-20','2004-05-10'),'wikipedia:2019 Indian general election':('2019-04-11','2019-05-19')}   # infobox lists phases without years
M={m:i for i,m in enumerate(['January','February','March','April','May','June','July','August','September','October','November','December'],1)}
def dates(v):
    v=re.sub(r'<ref.*?(</ref>|/>)','',v)
    out=[f'{a}-{int(b):02d}-{int(c):02d}' for a,b,c in re.findall(r'\{\{\s*(?:[Ss]tart date|[Ee]nd date|[Ss]tart and end dates)\s*\|(?:[a-z]+=[a-z]+\|)?\s*(\d{4})\|(\d{1,2})\|(\d{1,2})',v)]
    out+=[f'{a}-{int(b):02d}-{int(c):02d}' for a,b,c in re.findall(r'start and end dates\|\d{4}\|\d{1,2}\|\d{1,2}\|(\d{4})\|(\d{1,2})\|(\d{1,2})',v)]
    out+=[f'{y}-{M[m]:02d}-{int(d):02d}' for d,m,y in re.findall(r'(\d{1,2})(?:[–-]\d{1,2})?\s+('+'|'.join(M)+r')\s+(\d{4})',v)]
    return sorted(set(out))
titles=[(c,f'{y} {s}',t) for c,s,t in S for y in range(2000,2027)];out=[]
for i in range(0,len(titles),50):
    b=titles[i:i+50]
    j=requests.get('https://en.wikipedia.org/w/api.php',params=dict(action='query',prop='revisions',rvprop='content',rvslots='main',rvsection=0,titles='|'.join(t for _,t,_ in b),format='json',formatversion=2,redirects=1),headers=H,timeout=60).json()
    red={r['from']:r['to'] for r in j['query'].get('redirects',[])};pages={p['title']:p for p in j['query']['pages']}
    for c,t,ty in b:
        p=pages.get(t)
        if t in red or not p or p.get('missing'):continue
        m=re.search(r'\|\s*election_date\s*=\s*(.+?)\n\s*\|\s*[a-z_]+\s*=',p['revisions'][0]['slots']['main']['content'],re.S)
        ds=[d for d in dates(m.group(1)) if d[:4]==t[:4]] if m else []
        if ds and ('wikipedia:'+t) in FIX:ds=list(FIX['wikipedia:'+t])
        ds=[x for x in ds if (pd.Timestamp(x)-pd.Timestamp(ds[0])).days<=60]   # drops late single-constituency polls (India 2019 Vellore)
        if ds:out.append(dict(country=c,election_date=ds[0],last_round_date=ds[-1] if len(ds)>1 else None,election_type=ty,source='wikipedia:'+t))
    time.sleep(1)
w=pd.DataFrame(out);m=w.reset_index().merge(a,on=['country','election_type'],how='inner',suffixes=('','_p'))
dup=m[(pd.to_datetime(m.election_date)-pd.to_datetime(m.election_date_p)).abs().dt.days<=21]['index']   # 21d: two-round systems (Hungary 2002/2010: ParlGov keeps round 2)
d=pd.concat([a,w.drop(index=dup.unique())],ignore_index=True)
d=d.drop_duplicates(['country','election_type','election_date']).sort_values(['country','election_type','election_date']).reset_index(drop=True)
dt=pd.to_datetime(d.election_date);gap=dt.groupby([d.country,d.election_type]).diff().dt.days
med=gap.groupby([d.country,d.election_type]).transform('median');q=gap/med
d['gap_days']=gap;d['scheduled_or_snap']=np.select([q<0.85,q>=0.95],['snap','scheduled'],'unsure')
d['held']=dt<=pd.Timestamp.today().normalize()
d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print('rows',len(d),'countries',d.country.nunique(),d.scheduled_or_snap.value_counts().to_dict(),'future',int((~d.held).sum()))
