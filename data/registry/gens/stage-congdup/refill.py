"""One-off for p1h9: add to congress_trades.parquet (v1) what the raw pull of 2014..2026-12-29 holds and v1/v2 lack.
  copies  = 2nd and later identical rows of a filing: the published first row as v1 holds it, h + '-2', '-3', ...
  missing = trades never held (15 Senate filings of 2015-16; 205 rows of House filing fda235b3 cut by the old 500-row cap).
All get captured_at = now, backfill = True. No row already held is changed or removed. Usage: refill.py <refdata dir> <raw dir> [write]"""
import sys,os,glob,gzip,json,hashlib,re,pandas as pd
R,D=sys.argv[1].rstrip('/')+'/',sys.argv[2].rstrip('/')
S=open(os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders/congress_trades.py')).read()
TC=eval(S[S.index('_TC=[')+4:S.index(']',S.index('_TC=['))+1])
tid=lambda t:t[TC].astype(str).replace({'None':'','nan':'','NaT':'','<NA>':''}).agg('|'.join,axis=1).map(lambda x:hashlib.md5(x.encode()).hexdigest()[:16])
v1=pd.read_parquet(R+'congress_trades.parquet');v2=pd.read_parquet(R+'congress_trades_v2.parquet')
assert (tid(v2)==v2.trade_id.str.split('-').str[0]).all()
rows=[]
for f in sorted(glob.glob(D+'/*.json.gz')):rows+=json.load(gzip.open(f,'rt'))
x=pd.DataFrame(rows);x=x[x.recordType=='trade'].reset_index(drop=True)
x['_n']=x.astype(str).agg('|'.join,axis=1).pipe(lambda s:s.groupby(s).cumcount()+1)
for c in TC:
    if c not in x:x[c]=None
for c in('filedDate','transactionDate','notificationDate'):x[c]=pd.to_datetime(x[c],errors='coerce')
for c in('amountMin','amountMax','disclosureLagDays'):x[c]=pd.to_numeric(x[c]).astype('float64')
x['_t']=tid(x);x['_c']=x.groupby('_t').cumcount()+1;assert (x._c==x._n).all()
now=pd.Timestamp.now(tz='UTC');firsts=v2[~v2.trade_id.str.contains('-')].set_index('trade_id').h
m=x[(x._c==1)&~x._t.isin(set(firsts.index))].copy()
m['available_at']=(m.filedDate+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
m['h']=m._t.map(lambda t:hashlib.md5(('p1h9|'+t).encode()).hexdigest()[:16]);m['captured_at']=now;m['backfill']=True
base=pd.concat([v1.set_index('h',drop=False),m[[c for c in v1.columns if c in m]].set_index('h',drop=False)]);base=base[~base.index.duplicated()]
hof={**firsts.to_dict(),**dict(zip(m._t,m.h))}
c=x[x._c>1];cp=base.loc[c._t.map(hof)].copy().reset_index(drop=True);cp['h']=cp.h+'-'+c._c.astype(str).to_numpy();cp['captured_at']=now;cp['backfill']=True
have=set(v1.h);cp=cp[~cp.h.isin(have)];m=m[~m.h.isin(have)]
add=pd.concat([m[[c for c in v1.columns if c in m]],cp],ignore_index=True)
print('v1',len(v1),'missing',len(m),'copies',len(cp),flush=True)
if len(add):
    out=pd.concat([v1,add],ignore_index=True)[list(v1.columns)]
    for k in v1.columns:
        if out[k].dtype!=v1[k].dtype:out[k]=out[k].astype(v1[k].dtype)
    assert out.h.is_unique and out.iloc[:len(v1)].equals(v1)
    if 'write' in sys.argv[3:]:out.to_parquet(R+'congress_trades.parquet.part',index=False);os.replace(R+'congress_trades.parquet.part',R+'congress_trades.parquet');print('written',len(out))
