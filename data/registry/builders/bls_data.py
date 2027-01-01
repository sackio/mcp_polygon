"""BLS time series via apis bls-data (no key: 10y/query; maxItems cap 500 forces 1y windows, 25 series/query). Vintage table, append-only.
available_at INFERRED (UTC) as a conservative upper bound of the release date by family; values are latest-vintage as of captured_at (CES/LAUS get revised)."""
import sys,os,datetime as dt,pandas as pd,_apis_util as u
OUT='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/bls_series_vintages.parquet'
NAT=['CUSR0000SA0','CUUR0000SA0','CUSR0000SA0L1E','CUSR0000SAF1','CUSR0000SA0E','CUSR0000SAH1','CUSR0000SETB01',
'LNS14000000','LNS11300000','LNS12000000','LNS13000000','LNS11000000','LNS12300000','LNS13327709',
'CES0000000001','CES0500000001','CES3000000001','CES2000000001','CES6500000001','CES7000000001','CES9000000001','CES0500000003','CES0500000002','CES0500000008',
'WPSFD4','WPSFD49104','WPSFD49116','WPUFD4',
'JTS000000000000000JOL','JTS000000000000000HIL','JTS000000000000000TSL','JTS000000000000000QUL','JTS000000000000000LDL',
'CIU1010000000000I','CIU2020000000000I','EIUIR','EIUIQ']
ST=['AL','AK','AZ','AR','CA','CO','CT','DE','DC','FL','GA','HI','ID','IL','IN','IA','KS','KY','LA','ME','MD','MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ','NM','NY','NC','ND','OH','OK','OR','PA','RI','SC','SD','TN','TX','UT','VT','VA','WA','WV','WI','WY']
def avail(sid,d,period):
    y,m=int(d[:4]),int(d[5:7]);q=period.startswith('Q')
    if q: # quarterly ECI: end of month after quarter end ~ 31st
        m=int(period[1:])*3
    # month after reference
    ny,nm=(y+(m==12),m%12+1)
    f=sid[:3]
    if sid.startswith('JTS'):ny,nm=(ny+(nm==12),nm%12+1);day=8
    elif sid.startswith(('LNS','CES')):day=8
    elif sid.startswith('LAS'):day=24
    elif q:day=5
    else:day=16
    return pd.Timestamp(ny,nm,day,13,30,tz='UTC')  # 08:30 ET ~ 12:30-13:30Z
def rows(items):
    o=[]
    for x in items:
        d=x['date'] if x.get('date') else None
        if not d or x.get('value') is None:continue
        p=x['period']
        if p=='M13':continue
        o.append(dict(series_id=x['seriesId'],title=x.get('seriesTitle'),state=x.get('state'),measure=x.get('measure'),date=d,period=p,value=x['value'],preliminary=bool(x.get('preliminary')),
            available_at=avail(x['seriesId'],d,p)))
    return o
PROG='/mnt/nas/data/code/forks/mcp_polygon/.cache/bls_progress.json'
def jobs(y0,now):
    J=[]
    for a in range(y0,now+1):
        J+=[('nat',a,i) for i in range(0,len(NAT),25)]+[('st',a,i) for i in range(0,len(ST),25)]
    return J
def unpublished(a,body):
    """True when the gateway says the current year has no data yet (HTTP 400 until the first release, Feb national / Mar states). Any other failure, or this answer after March, still stops the run."""
    t=dt.date.today()
    if a!=t.year or t.month>3:return False
    try:r=u.requests.post('http://192.168.1.168:8091/bls-data/run',json=body,headers={'X-RapidAPI-Proxy-Secret':u.S},timeout=60)
    except Exception:return False
    return r.status_code==400 and 'no data for those series and years' in r.text
def run(j):
    k,a,i=j
    body={'seriesIds':NAT[i:i+25]} if k=='nat' else {'states':ST[i:i+25],'stateMeasures':['unemploymentRate']}
    body.update(startYear=a,endYear=a,maxItems=500)
    r=u.call('bls-data',body,tries=1)
    if r is None and unpublished(a,body):return []
    if r is None or r.get('truncated'):return None
    return rows(r['items'])
def main(mode,y0=1999,budget=24):
    import json
    now=dt.date.today().year
    done=set(map(tuple,json.load(open(PROG)))) if os.path.exists(PROG) else set()
    if mode=='auto':
        todo=[j for j in jobs(y0,now) if j not in done and j[1]<now-1]
        back=bool(todo);todo=todo[:budget] if back else jobs(now-1,now)
    allr=[];n=0
    for j in todo:
        r=run(j)
        if r is None:print('stop at',j);break
        allr+=r;n+=1
        if back:done.add(j)
    if back:json.dump(sorted(done),open(PROG,'w'))
    print('jobs',n,'of',len(todo),'rows',len(allr),'backfill',back)
    if allr:print('merged',u.merge(OUT,pd.DataFrame(allr),back))
if __name__=='__main__':main(sys.argv[1] if len(sys.argv)>1 else 'auto')
