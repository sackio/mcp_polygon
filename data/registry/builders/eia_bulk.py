"""EIA bulk series (PET,NG,STEO,TOTAL) -> refdata/eia_series_values.parquet (latest vintage, long), eia_series_meta.parquet,
eia_vintages.parquet (append-only: every new/changed (series,period) with captured_at = run time, first capture 2026-10-15).
Memory-bounded (11-29, k8s move: the pandas version OOMed at 8Gi): each archive is streamed line by line into parquet chunks of 1M rows,
and the weekly available_at, the diff against the previous values file and the vintage append run in DuckDB under EIA_DUCK_MEM (3GB).
Output columns, types and row order are those of the pandas version. Env: EIA_OUT_DIR (default refdata/), EIA_TMP (/tmp/eia)."""
import os,io,json,zipfile,requests,shutil,datetime as dt,pandas as pd,pyarrow as pa,pyarrow.parquet as pq,duckdb
R=os.environ.get('EIA_OUT_DIR') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
SRC='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'   # previous values/vintages are read from here (= R in production)
TMP=os.environ.get('EIA_TMP','/tmp/eia');shutil.rmtree(TMP,ignore_errors=True);os.makedirs(TMP)
H={'User-Agent':'ben@sack.io research'}
RAW=pa.schema([('ord','int64'),('dataset','string'),('series_id','string'),('period','string'),('value','double'),('series_last_updated','string')])
def num(x):   # pd.to_numeric(errors='coerce') on one value
    if x is None or isinstance(x,bool):return None if x is None else float(x)
    if isinstance(x,(int,float)):return float(x)
    try:return float(x)
    except Exception:return None
w=pq.ParquetWriter(TMP+'/raw.parquet',RAW);n=0;meta=[];buf={k:[] for k in RAW.names}
def flush():
    global buf
    if buf['ord']:w.write_table(pa.table(buf,schema=RAW))
    buf={k:[] for k in RAW.names}
for ds in('PET','NG','STEO','TOTAL'):
    zp=TMP+f'/{ds}.zip'
    with requests.get(f'https://www.eia.gov/opendata/bulk/{ds}.zip',headers=H,timeout=600,stream=True) as r:
        r.raise_for_status()
        with open(zp,'wb') as o:shutil.copyfileobj(r.raw,o,1<<20)
    z=zipfile.ZipFile(zp);f=z.open(z.namelist()[0])
    for l in f:
        try:j=json.loads(l)
        except Exception:continue
        if 'data' not in j or 'series_id' not in j:continue
        meta.append((ds,j['series_id'],j.get('name'),j.get('units'),j.get('f'),j.get('start'),j.get('end'),j.get('last_updated'),j.get('geography'),j.get('iso3166')))
        sid=j['series_id'];lu=j.get('last_updated')
        for p,v in j['data']:
            buf['ord'].append(n);buf['dataset'].append(ds);buf['series_id'].append(sid);buf['period'].append(None if p is None else str(p))
            buf['value'].append(num(v));buf['series_last_updated'].append(lu);n+=1
            if len(buf['ord'])>=1_000_000:flush()
    z.close();os.remove(zp);flush()
    print(ds,n,flush=True)
w.close()
m=pd.DataFrame(meta,columns=['dataset','series_id','name','units','f','start','end','last_updated','geography','iso3166']);del meta
now=pd.Timestamp.now('UTC')
con=duckdb.connect(config={'memory_limit':os.environ.get('EIA_DUCK_MEM','3GB'),'threads':2,'temp_directory':TMP+'/duck','max_temp_directory_size':os.environ.get('EIA_DUCK_TMP_MAX','2GB'),'preserve_insertion_order':True})
con.execute("SET TimeZone='UTC'")
con.register('mf',pa.Table.from_pandas(m.drop_duplicates('series_id')[['series_id','f']],preserve_index=False))
# weekly series with a known release lag: PET.W* published D+5, NG.NW2* D+6, at 10:30 ET (period is the week-ending date YYYYMMDD)
con.execute(f"""CREATE VIEW v AS SELECT r.ord, r.dataset, r.series_id, r.period, r.value, r.series_last_updated,
  CASE WHEN mf.f='W' AND length(r.period)=8 AND try_strptime(r.period,'%Y%m%d') IS NOT NULL
        AND (r.series_id LIKE 'PET.W%' OR r.series_id LIKE 'NG.NW2%')
       THEN timezone('America/New_York', CAST(try_strptime(r.period,'%Y%m%d') AS TIMESTAMP)
            + to_days(CASE WHEN r.series_id LIKE 'PET.W%' THEN 5 ELSE 6 END) + INTERVAL 10 HOUR + INTERVAL 30 MINUTE)
  END AS available_at
  FROM read_parquet('{TMP}/raw.parquet') r LEFT JOIN mf ON mf.series_id=r.series_id""")
cap=now.strftime('%Y-%m-%d %H:%M:%S.%f+00')
vp=SRC+'eia_series_values.parquet';ip=SRC+'eia_vintages.parquet';op=R+'eia_vintages.parquet'
def copy(q,out):
    con.execute(f"COPY ({q}) TO '{out}.part' (FORMAT PARQUET, ROW_GROUP_SIZE 1048576)");os.replace(out+'.part',out)
if os.path.exists(vp):
    con.execute(f"""CREATE TABLE chg AS SELECT v.ord FROM v LEFT JOIN read_parquet('{vp}') o ON o.series_id=v.series_id AND o.period=v.period
       WHERE o.series_id IS NULL OR (v.value IS DISTINCT FROM o.value)""")
    k=con.execute('SELECT count(*) FROM chg').fetchone()[0]
    if k:
        newq=f"""SELECT dataset,series_id,period,value,series_last_updated,TIMESTAMPTZ '{cap}' AS captured_at FROM v WHERE ord IN (SELECT ord FROM chg) ORDER BY ord"""
        old=f"SELECT dataset,series_id,period,value,series_last_updated,captured_at FROM read_parquet('{ip}')" if os.path.exists(ip) else None
        copy(f"{old} UNION ALL ({newq})" if old else newq,op)
    else:
        open(op+'.checked','a').close();os.utime(op+'.checked')   # 11-25: truncating an empty file does not move mtime on the NAS; catalog reads .checked mtime as freshness
    print('changed',k,flush=True)
else:
    copy(f"SELECT dataset,series_id,period,value,series_last_updated,TIMESTAMPTZ '{cap}' AS captured_at FROM v ORDER BY ord",op)   # baseline capture
copy("SELECT dataset,series_id,period,value,series_last_updated,available_at FROM v ORDER BY ord",R+'eia_series_values.parquet')
m.to_parquet(R+'eia_series_meta.parquet',index=False)
ok=con.execute('SELECT count(*) FROM v WHERE available_at IS NOT NULL').fetchone()[0]
print('series',len(m),'values',n,'weekly_with_available_at',ok)
shutil.rmtree(TMP,ignore_errors=True)
