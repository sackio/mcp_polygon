"""BLS monthly average retail prices (food, energy; item x area) via apis us-food-retail-prices -> refdata/us_food_retail_prices_vintages.parquet.
Areas: us + northeast/midwest/south/west (metros NOT pulled). Items: whole catalog incl. discontinued. Append-only vintages (hash h over all cols but available_at/captured_at/backfill) so a BLS revision appends a row; BLS average prices are normally unrevised.
available_at = first CPI release (econ_release_calendar_2003_2026, event=CPI, 08:30 ET -> UTC) after the reference month ends; months before the calendar fall back to the 15th of month+1 08:30 ET (pit_basis='heuristic'). Values as served by the gateway = latest; the first-pull (backfill=True) is NOT a historical vintage.
Usage: us_food_prices.py [backfill|daily]  (daily = last 4 months)"""
import sys,pandas as pd,_apis_util as u
from concurrent.futures import ThreadPoolExecutor
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
P=D+'us_food_retail_prices_vintages.parquet'
mode=sys.argv[1] if len(sys.argv)>1 else 'daily'
r=u.call('us-food-retail-prices',{'listItems':True,'includeDiscontinued':True,'maxItems':500})
if r is None or r.get('truncated'):print('FAIL items');raise SystemExit(1)
codes=[i['itemCode'] for i in r['items']]
start='1995-01' if mode=='backfill' else (pd.Timestamp.now()-pd.DateOffset(months=4)).strftime('%Y-%m')
A=['us','northeast','midwest','south','west']
def one(ia):
    c,a=ia;b={'items':[c],'areas':[a],'startMonth':start,'includeDiscontinued':True,'maxItems':500}
    try:
        q=u.requests.post('http://192.168.1.168:8091/us-food-retail-prices/run',json=b,headers={'X-RapidAPI-Proxy-Secret':u.S},timeout=300)
        if q.status_code==400 and 'publishes no current average price' in q.text:return []  # BLS has no series for this item x area: empty, not a failure
    except Exception:pass
    x=u.call('us-food-retail-prices',b)
    return None if x is None or x.get('truncated') else x['items']
with ThreadPoolExecutor(4) as ex:res=list(ex.map(one,[(c,a) for c in codes for a in A]))
fail=sum(v is None for v in res);rows=[i for v in res if v for i in v]
x=pd.DataFrame(rows)
if x.empty:print('FAIL',fail);raise SystemExit(1)
x=x.rename(columns={'itemCode':'item_code','areaCode':'area_code','changeFromPreviousMonth':'chg_mom','pctChangeFromPreviousMonth':'pct_mom','changeFromYearAgo':'chg_yoy','pctChangeFromYearAgo':'pct_yoy','seriesId':'series_id'})
cal=pd.read_parquet(D+'econ_release_calendar_2003_2026.parquet');cal=pd.to_datetime(cal[cal.event=='CPI'].release_date).sort_values().values
mm=pd.to_datetime(x.month.unique()+'-01');ends=mm+pd.offsets.MonthEnd(0)
import numpy as np
ix=np.searchsorted(cal,ends.values,side='right');ok=ix<len(cal)
rel=pd.Series(pd.NaT,index=mm,dtype='datetime64[ns]');rel[ok]=cal[ix[ok]]
# only trust the calendar where the matched release is within 45d of month end; else heuristic
h=mm+pd.offsets.MonthBegin(1)+pd.Timedelta(days=14)
use=ok&((rel.values-ends.values)<=np.timedelta64(45,'D'))
rel=pd.Series(np.where(use,rel.values,h.values),index=mm)
mp=dict(zip(mm.strftime('%Y-%m'),rel));bas=dict(zip(mm.strftime('%Y-%m'),np.where(use,'cpi_calendar','heuristic')))
x['pit_basis']=x.month.map(bas)
x['available_at']=(pd.to_datetime(x.month.map(mp))+pd.Timedelta(hours=8,minutes=30)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
n=u.merge(P,x,mode=='backfill')
print('rows',n,'fail_calls',fail,'items',x.item_code.nunique(),'months',x.month.min(),x.month.max(),x.pit_basis.value_counts().to_dict())
if not fail:open(P+'.checked','a').close();__import__('os').utime(P+'.checked')  # ran OK, nothing new: tells build_catalog the dataset is current though its mtime is old
