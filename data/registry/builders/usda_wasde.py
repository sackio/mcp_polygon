"""apis usda-wasde-crop-forecasts (USDA WASDE, every table, 2010-04+) -> refdata/usda_wasde.parquet. APPEND-ONLY vintage table: every monthly report's rows kept (reportMonth is the vintage).
Key (reportMonth,reportTitle,commodity,region,attribute,marketYear,status,period). available_at = releaseDate+releaseTime (America/New_York, source stamp; 12:00 now, 08:30 in 2010 -- use the source stamp, not an assumed 12:00).
Row = USDA value as published in that report; previousValue/change/changePct are USDA-vs-previous-report from the source. First run backfills 2010-04..latest (backfill=True: captured_at later than release, release stamps are real). Daily run re-reads the latest 2 report months; a row is appended when its (key,value) is new (restatement of a past report would appear as an extra row; take max captured_at).
Gateway caps 500 rows per call -> partition by commodity (any region), truncated pieces split by attribute. VALIDATED 2026-10-16: a region-only partition misses ~1.4k rows/month (Total Foreign, Major Exporters, Southeast Asia ...), commodity partition is the superset.
Env START=YYYY-MM overrides; VALIDATE=1 cross-checks 3 sample months with an independent partition and writes nothing."""
import os,re,sys,json,time,requests,pandas as pd,datetime as dt
from concurrent.futures import ThreadPoolExecutor
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/usda_wasde.parquet'
U='https://api.pushbuild.com/usda-wasde-crop-forecasts/run'
v=re.search(r'=\s*(\S+)',open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1).strip('"\'')
REG=['World','China','Brazil','Argentina','India','Canada','EU','Mexico','Russia','Ukraine','Australia','Other']
COM=['Corn','Soybean','Wheat','Cotton','Rice','Sugar','Beef','Pork','Broiler','Turkey','Eggs','Milk','Cheese','Butter','Whey','Dry','Oil','Meal','Grain','Poultry','Red Meat','Feed','Oilseed','Class','Total']
ATT=['Production','Yield','Exports','Imports','Ending','Beginning','Domestic','Price','Area','Harvest','Planted','Feed','Food','Seed','Crush','Use','Supply','Stocks','Consumption','Carcass','Residual','Loss','Trade','Total','Marketing','Farm','Dairy','Cow','Per','Net','Average','Season']
def q(**b):
    for k in range(8):
        try:
            r=requests.post(U,headers={'X-RapidAPI-Proxy-Secret':v},json=dict(b,maxItems=500,compareToPrevious=True),timeout=290);r.raise_for_status();return r.json()
        except Exception as e:time.sleep(5*(k+1))
    raise RuntimeError('gateway fail '+str(b))
def key(i):return (i['reportMonth'],i['reportTitle'],i['commodity'],i['region'],i['attribute'],i['marketYear'],i['status'],i['period'])
def get(m,out,**f):
    j=q(months=[m],**f)
    for i in j['items']:out[key(i)]=i
    return j['truncated']
def month(m,mode='commodity'):
    out={}
    if mode=='region':
        for r in REG:get(m,out,regions=[r])
        pieces=[dict(regions=['United States'],commodities=[c]) for c in COM]
    else:
        pieces=[dict(commodities=[c]) for c in COM]
    for p in pieces:
        if get(m,out,**p):
            for a in ATT:
                if get(m,out,attributes=[a],**p):print('TRUNC',m,p,a,flush=True)
    return out
def months(a,b):
    y,mo=map(int,a.split('-'));r=[]
    while f'{y}-{mo:02d}'<=b:r.append(f'{y}-{mo:02d}');mo+=1;y+=mo>12;mo=1 if mo>12 else mo
    return r
if os.environ.get('VALIDATE'):
    for m in('2010-04','2018-06','2026-10'):
        a=month(m,'region');b=month(m,'commodity');print(m,len(a),len(b),'only_region',len(set(a)-set(b)),'only_commodity',len(set(b)-set(a)),flush=True)
    sys.exit()
old=pd.read_parquet(O) if os.path.exists(O) else None
back=old is None
now=dt.date.today();last=f'{now.year}-{now.month:02d}'
start=os.environ.get('START') or ('2010-04' if back else months(f'{now.year-(now.month==1)}-{(now.month-2)%12+1:02d}',last)[0])
rows=[]
ms=months(start,last)
with ThreadPoolExecutor(3) as ex:
    def safe(m):
        try:return month(m)
        except Exception as e:print('MONTHFAIL',m,str(e)[:80],flush=True);return None
    res=list(ex.map(safe,ms))
for m,o in zip(ms,res):
    if o is None:o=safe(m)
    if o is None:print('GIVEUP',m,flush=True);continue
    rows+=list(o.values());print(m,len(o),flush=True)
d=pd.DataFrame(rows)
os.makedirs('/tmp/spa',exist_ok=True);d.to_pickle('/tmp/spa/wasde_rows.pkl')  # checkpoint of raw pulled rows
d['value']=pd.to_numeric(d.value,errors='coerce')
for c in('previousValue','change','changePct'):d[c]=pd.to_numeric(d[c],errors='coerce')
d['available_at']=pd.to_datetime(d.releaseDate+' '+d.releaseTime,format='mixed',dayfirst=False).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
d['captured_at']=pd.Timestamp.now(tz='UTC');d['backfill']=back
if old is not None:
    seen=set(zip(old.reportMonth,old.reportTitle,old.commodity,old.region,old.attribute,old.marketYear,old.status,old.period,old.value))
    d=d[[(*key(i),i['value']) not in seen for i in d.to_dict('records')]];d['backfill']=False
out=d if old is None else pd.concat([old,d],ignore_index=True)
out=out.sort_values(['available_at','reportTitle','commodity','region','attribute']).reset_index(drop=True)
out.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O)
print('usda_wasde',len(out),'new',len(d),out.available_at.min(),out.available_at.max())
