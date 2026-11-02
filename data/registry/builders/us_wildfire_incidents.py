"""NIFC WFIGS wildfire incidents via apis us-wildfire-incidents -> refdata/us_wildfire_incidents_vintages.parquet.
One row per (fireId, state-of-record) vintage: acres, containment, cost, cause, location etc. Append-only via _apis_util.merge: a changed incident (acres/containment/cost/updated) lands as a NEW row.
available_at = the incident's `updated` timestamp (UTC; INFERRED: the NIFC edit time, not our first-seen; fallback `discovered`). captured_at = when we saw it.
BACKFILL (history to 2014) holds only the CURRENT state of each historical incident: intermediate vintages (e.g. acres at day 3) are NOT recoverable; forward vintages accumulate from the first daily run.
The API has no upper date bound and caps 500/call, so history is fetched by a quadtree of near+radius circles (split while truncated), deduped by fireId. Types: wildfire+complex (prescribed burns excluded).
Usage: us_wildfire_incidents.py [backfill|daily]   (daily = scope current + last24h)"""
import sys,math,pandas as pd,_apis_util as u
P='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/us_wildfire_incidents_vintages.parquet'
mode=sys.argv[1] if len(sys.argv)>1 else 'daily'
T=['wildfire','complex'];seen={};calls=0;fail=0
def get(scope,**kw):
    global calls,fail
    calls+=1;r=u.call('us-wildfire-incidents',dict(scope=scope,types=T,maxItems=500,**kw),tries=3)
    if r is None:fail+=1
    return r
def take(r):
    for x in r['items']:seen[(x['fireId'],x.get('updated'))]=x
def quad(scope,lat,lon,rad,depth=0):
    r=get(scope,near=f'{lat:.4f},{lon:.4f}',radiusMiles=rad)
    if r is None:return
    take(r)
    if r['truncated'] and rad>1.5:
        d=rad/2/69.0;dl=d/max(math.cos(math.radians(lat)),0.2)
        for a in (-1,1):
            for b in (-1,1):quad(scope,lat+a*d,lon+b*dl,rad*0.75,depth+1)
if mode=='backfill':
    R=100;la=24.0
    while la<50:
        lo=-125.0;dl=1.3*R/69.0/math.cos(math.radians(la))
        while lo<-66:quad('all',la,lo,R);lo+=dl
        la+=1.3*R/69.0
    for pt in ((64.5,-150),(61,-150),(58,-135),(66,-165),(19.7,-155.5),(21.3,-157.8),(18.2,-66.5),(64.5,-145),(67,-150)):quad('all',pt[0],pt[1],300)
else:
    for sc in ('current','last24h'):
        r=get(sc)
        if r:
            take(r)
            if r['truncated']:
                for s in ('AK','CA','OR','WA','ID','MT','NV','UT','AZ','NM','CO','WY','TX','OK','FL','GA','NC','SC'):
                    q=get(sc,states=s)
                    if q:take(q)
df=pd.DataFrame(list(seen.values()))
if df.empty:print('no rows',calls,fail);sys.exit(1)
df['available_at']=pd.to_datetime(df['updated'].fillna(df['discovered']),utc=True)
df['discovered']=pd.to_datetime(df['discovered'],utc=True);df['updated']=pd.to_datetime(df['updated'],utc=True)
for c in ('contained','controlled','out'):
    if c in df:df[c]=pd.to_datetime(df[c],utc=True,errors='coerce')
n=u.merge(P,df,mode=='backfill')
print(f'{mode} calls={calls} fail={fail} fetched={len(df)} unique_fires={df.fireId.nunique()} total_rows={n}')
