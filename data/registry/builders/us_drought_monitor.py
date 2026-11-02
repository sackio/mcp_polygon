"""US Drought Monitor weekly (apis us-drought-monitor) -> data/refdata/us_drought_monitor_weekly.parquet. Levels: us (Total, CONUS) + every state, 2000-01-04+.
week = valid Tuesday; available_at = Thursday release 08:30 ET (week+2d; INFERRED from USDM schedule, holiday shifts possible). Append-only on value change.
Daily run: last 6 weeks. START=YYYY-MM-DD env = backfill start (full: 2000-01-01). County level not built (4M+ rows) - ask."""
import os,sys,datetime as dt,pandas as pd
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)));from _apis_util import call,merge
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/us_drought_monitor_weekly.parquet'
ST='AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY PR'.split()
st=os.environ.get('START');back=bool(st)
a=dt.date.fromisoformat(st) if st else dt.date.today()-dt.timedelta(days=42);end=dt.date.today()
rows=[];bad=[]
def pull(body,a,b):
    j=call('us-drought-monitor',dict(body,dateFrom=a.isoformat(),dateTo=b.isoformat(),maxItems=500))
    if j is None:bad.append((body.get('level'),a,b));return []
    if j.get('truncated') or j['count']>=500:
        if b-a<=dt.timedelta(days=7):bad.append(('TRUNC',a,b));return j['items']
        m=a+(b-a)//2;return pull(body,a,m)+pull(body,m+dt.timedelta(days=1),b)
    return j['items']
d=a
while d<=end:
    e=min(d+dt.timedelta(days=364),end)
    rows+=pull({'level':'us'},d,e)
    # state level: all states per call, split recursively by date to stay <500 rows
    rows+=pull({'level':'state','states':ST},d,e)
    print('chunk',d,e,len(rows),flush=True);d=e+dt.timedelta(days=1)
x=pd.DataFrame(rows).drop_duplicates()
x['week']=pd.to_datetime(x.week)
x['available_at']=(x.week+pd.Timedelta(days=2,hours=8,minutes=30)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
print('rows',merge(O,x,back),'weeks',x.week.min().date(),x.week.max().date(),'areas',x.area.nunique(),'bad',bad[:5])
