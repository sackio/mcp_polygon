"""STOCK Act periodic transaction reports (apis congress-stock-trades; House Clerk PTR PDFs + Senate eFD) -> data/refdata:
  congress_trades.parquet           one row per trade (recordType=trade): chamber, member, state, stateDistrict, filingId, filedDate, owner, asset, assetType, ticker, type,
                                    transactionDate, notificationDate, amount(+Min/Max), filingStatus, subholdingOf, disclosureLagDays, reportUrl
  congress_filings_scanned.parquet  filing-level rows with NO machine-readable trades (scanned paper reports): the coverage gap, counted not parsed
available_at = filedDate 23:59 America/New_York (backfill: INFERRED end-of-day; the source has no filing timestamp). Rows first seen later than that carry captured_at > available_at - use backfill flag.
Append-only on value change (amended filings appear as new vintages). Daily run: last 14 days of filings. START=YYYY-MM-DD env = backfill (full: 2013-01-01). Windows 14d, halved when a call hits CAP rows / 1000 filings."""
import os,sys,datetime as dt,pandas as pd
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)));from _apis_util import call,merge
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';T=R+'congress_trades.parquet';F=R+'congress_filings_scanned.parquet'
st=os.environ.get('START');back=bool(st);end=dt.date.fromisoformat(os.environ['END']) if os.environ.get('END') else dt.date.today();a=dt.date.fromisoformat(st) if st else end-dt.timedelta(days=14)
import time;_T0=time.time()-2   # 2 s: file-server clock
rows=[];bad=[];CAP=20000   # 12-25: at 500 one House filing of 2,896 trades (20035402, filed 12-22) was cut, and each split re-read everything (278 s against ~50 s)
def pull(x,y,ch=None):
    j=call('congress-stock-trades',dict({'fromDate':x.isoformat(),'toDate':y.isoformat(),'maxItems':CAP,'maxFilings':1000},**({'chamber':ch} if ch else {})))
    if j is None:bad.append((x,y));return []
    nf=len({i['filingId'] for i in j['items']})
    if (j.get('truncated') or j['count']>=CAP or nf>=1000):
        if y>x:m=x+(y-x)//2;return pull(x,m,ch)+pull(m+dt.timedelta(days=1),y,ch)
        if ch is None:return pull(x,y,'house')+pull(x,y,'senate')
        bad.append(('TRUNC',x,ch))
    return j['items']
d=a
while d<=end:
    e=min(d+dt.timedelta(days=13),end);rows+=pull(d,e)
    if (d-a).days%182<14:print('at',d,len(rows),flush=True)
    d=e+dt.timedelta(days=1)
# 12-29 (p1h9, quantum-navigator 7a57686b): identical rows of one filing are separate trades. Windows never overlap, so a repeat inside a pull is
# the filing's own. The first keeps its h and trade_id; the 2nd and later get -2, -3. Filing-level rows still count once.
x=pd.DataFrame(rows);x['_copy']=x.astype(str).agg('|'.join,axis=1).pipe(lambda s:s.groupby(s).cumcount()+1);x=x[(x._copy==1)|(x.recordType=='trade')]
x['filedDate']=pd.to_datetime(x.filedDate)
x['available_at']=(x.filedDate+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
tr=x[x.recordType=='trade'].dropna(axis=1,how='all');fi=x[x.recordType=='filing'].drop(columns='_copy').dropna(axis=1,how='all')
for c in('transactionDate','notificationDate'):
    if c in tr:tr[c]=pd.to_datetime(tr[c],errors='coerce')
print('trades',merge(T,tr,back,copy='_copy'),'filings_scanned',merge(F,fi,back),'range',x.filedDate.min().date(),x.filedDate.max().date(),'bad',bad[:5],flush=True)
if any(b[0]=='TRUNC' for b in bad):print('RED truncated days',bad,file=sys.stderr,flush=True)
# v2 (11-16, desk 105 measured; registry measured 1,303/1,303 live rows captured after filedDate 23:59, median 177 h):
# available_at = captured_at for backfill=False rows (when we first had the row); filedDate 23:59 ET kept only for backfill=True history.
_t=pd.read_parquet(T);_m=~_t['backfill'].astype(bool)
_t['filed_available_at']=_t['available_at']
_t.loc[_m,'available_at']=pd.to_datetime(_t.loc[_m,'captured_at'],utc=True).astype(_t['available_at'].dtype)
# 11-21 (quantum-navigator): public time from congress_ptr_public_v1 (built right after this script). backfill rows -> public time;
# live rows -> max(captured_at, public) so a replay never sees a row before we held it. Filings not yet in the public file keep the old value.
_P=R+'congress_ptr_public_v1.parquet'
if os.path.exists(_P):
    _pub=_t['filingId'].map(pd.read_parquet(_P,columns=['filingId','available_at']).set_index('filingId')['available_at']).astype(_t['available_at'].dtype)
    _t['available_at']=_t['available_at'].where(_pub.isna(),_pub.where(~_m,pd.concat([_t['available_at'],_pub],axis=1).max(axis=1)))
# 11-27 (quantum-reviewer): captured_at is stamped in merge() before the v2 write, 0.07-1.24 s earlier over 8 measured runs (snapshot
# capture_at = v2 mtime). Live rows -> never before captured_at rounded up to the minute + 1 min, which covers the write with >= 58 s.
_cw=(pd.to_datetime(_t['captured_at'],utc=True).dt.ceil('min')+pd.Timedelta(minutes=1)).astype(_t['available_at'].dtype)
_t.loc[_m,'available_at']=pd.concat([_t.loc[_m,'available_at'],_cw[_m]],axis=1).max(axis=1)
# quantum-reviewer c7fd126 condition: log this run's captured_at -> v2 write lag; if it exceeds 55 s, move this run's live rows to
# the write time + 1 min (only ever later). The margin above is ~60 s against 0.07-1.24 s measured.
_run=pd.to_datetime(_t['captured_at'],utc=True).max();_now=pd.Timestamp.now(tz='UTC');_lag=(_now-_run).total_seconds()
_new=os.path.getmtime(T)>=_T0   # this run appended rows (merge wrote v1). 12-25: was mtime-_run<600, true for any later run too, so a run with no new rows moved the last run's rows to its own time (2,440 rows, 17:06Z -> 23:25Z)
if _new and _lag>55:
    _r=_m&(pd.to_datetime(_t['captured_at'],utc=True)==_run)
    _f=pd.Series(_now.ceil('min')+pd.Timedelta(minutes=1),index=_t.index).astype(_t['available_at'].dtype)
    _t.loc[_r,'available_at']=pd.concat([_t.loc[_r,'available_at'],_f[_r]],axis=1).max(axis=1)
# 12-10 (quantum-data, plan:P20): public_at = congress_ptr_public_v1 stamp for the filingId, max(available_at, first_seen_at) + 60 s,
# for event:congress_trade. A filing not yet in the public file falls back to this row's available_at (never earlier).
_pp=pd.read_parquet(_P,columns=['filingId','available_at','first_seen_at']) if os.path.exists(_P) else pd.DataFrame(columns=['filingId','available_at','first_seen_at'])
_ps=(pd.concat([pd.to_datetime(_pp['available_at'],utc=True),pd.to_datetime(_pp['first_seen_at'],utc=True)],axis=1).max(axis=1)+pd.Timedelta(seconds=60))
_ps.index=_pp['filingId']
_t['public_at']=_t['filingId'].map(_ps[~_ps.index.duplicated()]).astype(_t['available_at'].dtype).fillna(_t['available_at'])
# 12-10 quantum-navigator ruling 154b948a: event:congress_trade serves only the live capture path. capture_path 'live' = not backfill AND
# available_at >= 2026-10-18 00:00Z (measured 12-10: the two coincide, 3,221 live rows, 0 backfill rows at/after the floor).
_FLOOR=pd.Timestamp('2026-10-18',tz='UTC')
_t['backfill']=_t['backfill'].astype('boolean').fillna(False).astype(bool)   # never null (quantum-reviewer b55afa1d)
_live=(~_t['backfill'].astype(bool))&(pd.to_datetime(_t['available_at'],utc=True)>=_FLOOR)
_t['capture_path']=pd.Series('backfill',index=_t.index).mask(_live,'live')   # string: registry alias filters are string-only (quantum-data 12-10)
# RED: no row before the floor and no backfill row is captured_live
_l=_t.capture_path.eq('live')
assert _t['backfill'].notna().all() and _t['backfill'].dtype==bool, 'backfill null RED'
assert not (_l&(pd.to_datetime(_t['available_at'],utc=True)<_FLOOR)).any() and not (_l&_t['backfill'].astype(bool)).any(), 'capture_path RED'
# HISTORY + ONE ROW PER TRADE (quantum-data 12-25, plan:P20; quantum-navigator ddb8b244 replaces ruling 154b948a).
# Goes in congress_trades.py right before the v2 write. h hashes whichever columns a pull returned, so one trade got a new h whenever
# the column set changed. trade_id hashes a FIXED column list; the first capture of each trade is kept (v1 keeps every row).
import hashlib
import pandas as pd
_TC=['chamber','member','lastName','state','stateDistrict','filingId','filedDate','reportUrl','recordType','owner','asset','assetType',
     'ticker','type','transactionDate','notificationDate','amount','amountMin','amountMax','filingStatus','subholdingOf',
     'disclosureLagDays','reportTitle','comment','description']
def history(t, pub):
    """t = v2 rows, pub = congress_ptr_public_v1. avail_basis: source (House PDF posted time -> its next 09:15 ET listing),
    modelled (next weekday 09:30 ET after the filing date), captured (we held it live)."""
    s=t[_TC].astype(str).replace({'None':'','nan':'','NaT':'','<NA>':''}).agg('|'.join,axis=1)
    t=t.assign(trade_id=s.map(lambda x:hashlib.md5(x.encode()).hexdigest()[:16])+t.h.str.extract(r'(-\d+)$')[0].fillna(''))
    t=t.sort_values(['captured_at','h'],kind='stable').drop_duplicates('trade_id').sort_index()
    p=pub.drop_duplicates('filingId').set_index('filingId'); b=t['backfill'].astype(bool)
    rule=pd.to_datetime(t.filingId.map(p.rule_at),utc=True); src=t.filingId.map(p.pdf_last_modified).notna()
    av=(rule+pd.Timedelta(minutes=2)).astype(t.available_at.dtype)   # the same 2 min as congress_ptr_public_v1 (09:17 ET)
    cap=(pd.to_datetime(t.captured_at,utc=True).dt.ceil('min')+pd.Timedelta(minutes=1)).astype(t.available_at.dtype)
    av=av.where(rule.notna(),cap); b0=b&rule.isna()   # no public time yet: from our capture, never earlier
    t['available_at']=t.available_at.where(~b,av); t['public_at']=t.public_at.where(~b,av)
    t['avail_basis']=pd.Series('captured',index=t.index).mask(b&src,'source').mask(b&~src&~b0,'modelled')
    # 12-29 (p1h9): a repeat row (-2, -3) is never shown before the first row of the same trade
    k=t.trade_id.str.contains('-'); f=t.trade_id[k].str.split('-').str[0]
    for c in('available_at','public_at'):
        v=t.set_index('trade_id')[c]; t.loc[k,c]=pd.concat([t.loc[k,c],f.map(v).astype(t[c].dtype)],axis=1).max(axis=1)
    assert t.trade_id.is_unique and t.available_at.notna().all()
    assert (t.available_at[~b]>=pd.to_datetime(t.captured_at,utc=True)[~b]).all(), 'live row before its capture'
    return t
_t=history(_t,pd.read_parquet(_P))
_o=R+'congress_trades_v2.parquet';_t.to_parquet(_o+'.part',index=False);os.replace(_o+'.part',_o)
print('congress_v2 write lag s',round(_lag,2),'no new rows' if not _new else ('restamped' if _lag>55 else 'ok'),'file lag s',round(os.path.getmtime(_o)-_run.timestamp(),2),flush=True)
print('v2',len(_t),'live rows re-timed',int(_m.sum()),flush=True)
