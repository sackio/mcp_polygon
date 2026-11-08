#!/usr/bin/env python3
"""options_day_top500: OPRA day_aggs parsed, restricted to underlyings that were EVER in the PIT top-500 by trailing-60d median
dollar volume (stock_day_aggs_unadj, ranked on data through D-1). Row filter is a superset (any day), not a per-day membership flag.
Output refdata/options_day_top500/YYYY.parquet: date, root, adj, expiry, cp, strike, o,h,l,c,v,n. root has trailing digit stripped; adj=True when the OPRA root had one (adjusted contract after corp action).
Usage: options_day_top500.py [--full] [YYYY ...]  (default all years 2014..now). An existing year file is EXTENDED: only days after its last
date are parsed, and old row groups are streamed into the new file one at a time (peak ~1 row group + 8 day-parsers, not the year; 11-08 memory
cut for k8s 12Gi). --full rebuilds the named years. The universe is cached in _universe.parquet and extended from ranks over the last 250 calendar days minus the first 61 sessions (partial windows):
"ever top-500" is a monotone union, so appending a later window gives the same set as recomputing from 2014 (any day the cached run missed
falls inside the window)."""
import os,re,sys,glob,numpy as np,pandas as pd,pyarrow as pa,pyarrow.parquet as pq
from multiprocessing import Pool
R='/mnt/store/zpolygon/us_options_opra/day_aggs_v1';D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';O=os.environ.get('OT_DIR',D+'options_day_top500/');os.makedirs(O,exist_ok=True)
def universe():
    p=O+'_universe.parquet'
    old=set(pd.read_parquet(p).ticker) if os.path.exists(p) and not FULL else set()
    lo=(pd.Timestamp.now()-pd.Timedelta(days=250)).strftime('%Y-%m-%d') if old else '2014-01-01'
    s=pq.read_table(D+'stock_day_aggs_unadj.parquet',columns=['date','ticker','c','v'],filters=[('date','>=',lo)]).to_pandas()
    s=s[s.date>=lo];s['dv']=s.c*s.v
    w=s.pivot_table(index='date',columns='ticker',values='dv').sort_index()
    m=w.rolling(60,min_periods=40).median().shift(1)
    rk=m.rank(axis=1,ascending=False)
    if old:rk=rk.iloc[61:]   # first 61 rows of a cut window hold partial (min_periods) medians that a full-history run never sees
    ever=sorted(old|set(rk.columns[(rk<=500).any()]))
    pd.DataFrame({'ticker':ever}).to_parquet(p+'.part',index=False);os.replace(p+'.part',p);return set(ever)
RX=re.compile(r'^O:([A-Z]+)(\d?)(\d{6})([CP])(\d{8})$')
U=None;FULL='--full' in sys.argv
def day(f):
    d=pd.read_parquet(f)
    x=d.ticker.str.extract(r'^O:([A-Z]+)(\d?)(\d{6})([CP])(\d{8})$')
    ok=x[0].notna()&x[0].isin(U)
    d=d[ok];x=x[ok]
    out=pd.DataFrame({'date':pd.Timestamp(os.path.basename(f)[:10]),'root':x[0].values,'adj':(x[1]!='').values,
      'expiry':pd.to_datetime(x[2],format='%y%m%d').values,'cp':x[3].values,'strike':x[4].astype('int64').values/1000.0,
      'o':d.open.values,'h':d.high.values,'l':d.low.values,'c':d.close.values,'v':d.volume.values,'n':d.transactions.values})
    return out
def last_date(f):
    m=pq.ParquetFile(f).metadata;j=m.schema.to_arrow_schema().get_field_index('date')
    return pd.Timestamp(max(m.row_group(k).column(j).statistics.max for k in range(m.num_row_groups)))
if __name__=='__main__':
    U=universe();print('universe',len(U),flush=True)
    yrs=[a for a in sys.argv[1:] if a!='--full'] or [str(y) for y in range(2014,pd.Timestamp.now().year+1)]
    nw=int(os.environ.get('OT_WORKERS',0)) or min(8,len(os.sched_getaffinity(0)))   # was Pool(32): 32 day-parsers OOM'd an 18Gi/4-cpu pod (k8s 11-07)
    with Pool(nw) as pool:
        for y in yrs:
            fs=sorted(glob.glob(f'{R}/{y}/*/*.parquet'))
            if y=='2014':fs=[f for f in fs if os.path.basename(f)>='2014-06-02']
            f=O+y+'.parquet';old=None
            if os.path.exists(f) and not FULL:
                old=pq.ParquetFile(f);ld=last_date(f);fs=[x for x in fs if pd.Timestamp(os.path.basename(x)[:10])>ld]
                if not fs:print(y,'no new days; last',ld.date(),flush=True);continue
            if not fs:continue
            w=None;sch=old.schema_arrow if old else None;n=0;nd=0;mx=None
            try:
                if old:
                    w=pq.ParquetWriter(f+'.part',sch)
                    for k in range(old.num_row_groups):t=old.read_row_group(k);w.write_table(t);n+=t.num_rows
                for d in pool.imap(day,fs,chunksize=1):
                    if d.empty:continue
                    t=pa.Table.from_pandas(d,schema=sch,preserve_index=False) if sch else pa.Table.from_pandas(d,preserve_index=False)
                    if w is None:sch=t.schema;w=pq.ParquetWriter(f+'.part',sch)
                    w.write_table(t);n+=len(d);nd+=1;mx=d.date.iloc[0]
            finally:
                if w:w.close()
            if w is None:continue
            os.replace(f+'.part',f)
            print(y,len(fs),'new days parsed,',nd,'written;',n,'rows; last',mx.date() if mx is not None else '-',flush=True)
