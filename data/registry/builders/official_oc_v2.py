"""stock_official_open_close_v2 = stock_official_open_close_v1 (ours: 2003-09..2020 + 2026 shards) UNION quantum-data official-oc-v1 day files
(/mnt/server5/zquantum/qf-data/official-oc-v1/YYYY/MM/YYYY-MM-DD.parquet, 2021-01-04+) for every date v1 lacks; ours wins on overlap.
Same columns as v1; date taken from the quantum file name. Full rebuild each run (streams, ~2 GB RSS). Requested by thread-tradedesk-115 (v1 had no 2021-2025)."""
import pyarrow.parquet as pq,pyarrow as pa,pyarrow.compute as pc,glob,os,datetime as dt
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';V1=R+'stock_official_open_close_v1.parquet';OUT=R+'stock_official_open_close_v2.parquet'
Q='/mnt/server5/zquantum/qf-data/official-oc-v1/'
pf=pq.ParquetFile(V1);sch=pf.schema_arrow;have=set()
w=pq.ParquetWriter(OUT+'.part',sch,compression='zstd')
for i in range(pf.num_row_groups):
    t=pf.read_row_group(i);have|=set(pc.unique(t['date']).to_pylist());w.write_table(t)
nq=added=0
for f in sorted(glob.glob(Q+'*/*/*.parquet')):
    d=dt.datetime.strptime(os.path.basename(f)[:10],'%Y-%m-%d')
    if d in have:continue
    t=pq.read_table(f);t=t.append_column('date',pa.array([d]*t.num_rows,pa.timestamp('us'))).select(sch.names).cast(sch)
    w.write_table(t);added+=t.num_rows;nq+=1
w.close();assert nq>=1400,'quantum day files missing: %d'%nq
os.replace(OUT+'.part',OUT);print('official_oc_v2 quantum_days',nq,'quantum_rows',added,'v1_days',len(have))
