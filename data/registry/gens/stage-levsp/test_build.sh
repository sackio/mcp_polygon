#!/usr/bin/env bash
# stage-levsp dry build (k8s Job, scratch only): merged asof_v1 file -> scratch capture -> build_versions under the STAGED gen;
# splice builder -> build_versions; prints visibility checks. Writes nothing outside $W except the merged staging file.
set -euo pipefail
R=/mnt/nas/data/code/forks/mcp_polygon/data/registry; RD=/mnt/nas/data/code/forks/mcp_polygon/data/refdata
W=/tmp/w; mkdir -p $W/snap/levinv_etfs_asof_v1 $W/reg/gens $W/store
export QF_PIPELINE=/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline PYTHONPATH=/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline
python3 - <<'P'
import pandas as pd, hashlib, shutil
RD='/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
a=pd.read_parquet(f'{RD}/levinv_etfs_asof_v1.parquet'); b=pd.read_parquet(f'{RD}/_staging_levinv_asof_ext_2025-11_2026-10.parquet')
assert a.dtypes.equals(b.dtypes) and not set(a.date)&set(b.date)
m=pd.concat([a,b],ignore_index=True).sort_values(['date','ticker'],kind='stable').reset_index(drop=True)
o=f'{RD}/_staging_levinv_etfs_asof_v1_2016-10_2026-10.parquet'; m.to_parquet(o,index=False)
h=hashlib.sha256(open(o,'rb').read()).hexdigest(); print('merged',len(m),m.date.min(),m.date.max(),m.date.nunique(),'sha256',h)
shutil.copy(o,'/tmp/w/snap/levinv_etfs_asof_v1/2026-12-20T0500.parquet')
open('/tmp/w/snap/levinv_etfs_asof_v1/_captures.tsv','w').write(f'capture_at\tfile\tsha256\n2026-12-20T10:00:00+00:00\t2026-12-20T0500.parquet\t{h}\n')
P
cp $R/visible.py $R/load.py $R/xnys_closures.txt $R/lane_state.json $R/revoked.json $W/reg/ 2>/dev/null || true
cp $R/gens/stage-levsp/registry_v0.json $W/reg/registry_v0.json
python3 $R/builders/levinv_etfs_splice.py --asof-file $RD/_staging_levinv_etfs_asof_v1_2016-10_2026-10.parquet --out $W/levinv_etfs_splice_v1.parquet
python3 - <<'P'
import json
c=json.load(open('/mnt/nas/data/code/forks/mcp_polygon/data/registry/catalog.json'))
c['datasets']=[e for e in c['datasets'] if e['name']!='levinv_etfs_splice_v1']+[{'name':'levinv_etfs_splice_v1','path':'/tmp/w/levinv_etfs_splice_v1.parquet','avail_col':'available_at','asof_cadence':'minute','latest_per':['date','ticker']}]
json.dump(c,open('/tmp/w/reg/catalog.json','w'))
P
cd /tmp
for n in levinv_etfs_asof_v1 levinv_etfs_splice_v1; do
  timeout 900 python3 -m qfdata.asof.build_versions $n --registry $W/reg/registry_v0.json --regdir $W/reg --snapshots-root $W/snap --snapshots $W/snap --store $W/store --vintages '' 2>&1 | tail -4
done
python3 - <<'P'
import pandas as pd
for n in ['levinv_etfs_asof_v1','levinv_etfs_splice_v1']:
    v=pd.read_parquet(f'/tmp/w/store/{n}/versions.parquet'); v=v[v.ticker!='__planted__']
    v['vis']=pd.to_datetime(v.visible_at.astype('int64'),utc=True).dt.tz_convert('America/New_York')
    print(n,len(v),'dates',v.date.nunique(),v.date.min(),v.date.max())
    for d,t in [('2016-10-31','TVIX'),('2017-06-30','XIV'),('2019-06-28','TVIX'),('2025-10-31','SQQQ'),('2026-10-30','SQQQ'),('2026-11-16','SQQQ'),('2026-11-20','SQQQ')]:
        x=v[(v.date==pd.Timestamp(d))&(v.ticker==t)]
        print(' ',d,t,'rows',len(x),'vis',list(x.vis.astype(str))[:3])
    g=v.groupby('date').vis.min(); print('  first vis',g.iloc[0],'| max lag days', ((g.index.tz_localize('America/New_York') - g)*-1).max())
P
