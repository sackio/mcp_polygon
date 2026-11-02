#!/usr/bin/env python3
"""Roots with listed options that traded, per month -> refdata/optionable_roots_monthly.parquet.
Source: raw OPRA day_aggs_v1 (/mnt/store/zpolygon/us_options_opra/day_aggs_v1/YYYY/MM/*.parquet; server5-local), 2014-06+. cols: month (YYYY-MM-01), root, n_days (trading days with >=1 contract bar), first_day, last_day, adj_root (root ends in a digit = split/corporate-action adjusted root), available_at (UTC, = first instant after month end, INFERRED).
Optionable = the root had a traded contract bar that month (a listed-but-never-traded root is missed; low-volume roots are present only if any contract printed). Daily run recomputes the current and previous month. Usage: optionable_roots_monthly.py [backfill|daily]"""
import sys,os,glob,collections,pandas as pd,pyarrow.parquet as pq,pyarrow.compute as pc
from multiprocessing import Pool
S='/mnt/store/zpolygon/us_options_opra/day_aggs_v1';O=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata','optionable_roots_monthly.parquet')
def day(f):
    try:
        t=pq.read_table(f,columns=['ticker']).column(0).combine_chunks()
        r=pc.unique(pc.utf8_slice_codeunits(t,2,-15)) if False else pc.unique(pc.utf8_slice_codeunits(t,2,-15))
        return os.path.basename(f)[:10],[x for x in r.to_pylist() if x]
    except Exception as e:return os.path.basename(f)[:10],None
def main(months):
    fs=sorted(f for m in months for f in glob.glob(f'{S}/{m[:4]}/{m[5:7]}/*.parquet'))
    agg=collections.defaultdict(lambda:[0,None,None]);bad=0
    with Pool(4) as p:
        for d,rs in p.imap_unordered(day,fs,chunksize=2):
            if rs is None:bad+=1;continue
            for r in rs:
                a=agg[(d[:7],r)];a[0]+=1;a[1]=d if a[1] is None or d<a[1] else a[1];a[2]=d if a[2] is None or d>a[2] else a[2]
    df=pd.DataFrame([(k[0]+'-01',k[1],v[0],v[1],v[2]) for k,v in agg.items()],columns=['month','root','n_days','first_day','last_day'])
    df['adj_root']=df.root.str[-1].str.isdigit()
    df['available_at']=(pd.to_datetime(df.month)+pd.offsets.MonthBegin(1)).dt.tz_localize('UTC')
    return df,bad
mode=sys.argv[1] if len(sys.argv)>1 else 'daily'
if mode=='backfill':months=[m.strftime('%Y-%m') for m in pd.period_range('2014-06',pd.Timestamp.now().strftime('%Y-%m'),freq='M')]
else:
    n=pd.Period(pd.Timestamp.now(),'M');months=[str(n-1),str(n)]
df,bad=main(months)
if mode!='backfill' and os.path.exists(O):
    old=pd.read_parquet(O);df=pd.concat([old[~old.month.str[:7].isin(months)],df],ignore_index=True)
df=df.sort_values(['month','root']).reset_index(drop=True);df.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print('months',df.month.nunique(),'rows',len(df),'roots',df.root.nunique(),'bad_files',bad)
