"""One-time labels for sec_13f_institutional_v1 (avail_basis, computed_at), staged copy only. Existing values unchanged."""
import pandas as pd, hashlib, datetime as dt
src='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_13f_institutional_v1.parquet'
d=pd.read_parquet(src); n=len(d); FC=pd.Timestamp('2026-12-18T17:42:47Z')
assert (d.available_at<FC).all()
o=d.assign(avail_basis='history',computed_at=pd.Series(FC,index=d.index).astype('datetime64[us, UTC]'))
now=dt.datetime.now(dt.timezone.utc).replace(microsecond=0); f=now.strftime('%Y-%m-%dT%H%M')+'.parquet'
D='_snapshots/sec_13f_institutional_v1/'; o.to_parquet(D+f,index=False)
h=hashlib.sha256(open(D+f,'rb').read()).hexdigest()
open(D+'_captures.tsv','w').write(f'capture_at\tfile\tsha256\n{now.isoformat()}\t{f}\t{h}\n')
print('rc=0 n_in',n,'n_out',len(o),now.isoformat())
