"""Import for its side effect: DataFrame.to_parquet(<str path ending .parquet>) writes <path>.part then os.replace()s it,
so a reader of a shared refdata file never sees a truncated/partial file mid-write (2026-10-23: stock_day_aggs_adj read as
0 bytes / 'Snappy decompression failure' during the 07:00 regen). Directory / partitioned / buffer targets are untouched."""
import os,pandas as pd
_orig=pd.DataFrame.to_parquet
def _to_parquet(self,path=None,*a,**k):
    if isinstance(path,str) and path.endswith('.parquet') and not k.get('partition_cols'):
        r=_orig(self,path+'.part',*a,**k);os.replace(path+'.part',path);return r
    return _orig(self,path,*a,**k)
if getattr(pd.DataFrame.to_parquet,'__name__','')!='_to_parquet':pd.DataFrame.to_parquet=_to_parquet
