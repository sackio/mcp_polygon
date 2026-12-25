"""One-off: add line_no (position in the filing, from 1, in file order) to sec_insider_nonderiv.parquet and drop the second copy of a filing listed on two days.
python3 build_line_no.py <in> <out>"""
import sys,duckdb,pyarrow as pa,pyarrow.parquet as pq,numpy as np,pandas as pd
i,o=sys.argv[1:3]; t=pq.read_table(i); assert 'line_no' not in t.column_names
k=pd.DataFrame({'a':t['accession'].to_pandas(),'f':t['filed'].to_pandas()})
keep=(k.f==k.groupby('a').f.transform('min')).to_numpy(); print('rows',len(k),'dropped as a later copy',int((~keep).sum()),k.a[~keep].unique().tolist())
n=(k[keep].groupby('a').cumcount()+1).astype('int32').to_numpy()
u=t.filter(pa.array(keep)).append_column(pa.field('line_no',pa.int32()),pa.array(n))
pq.write_table(u,o,row_group_size=1_048_576,compression='zstd' if pq.ParquetFile(i).metadata.row_group(0).column(0).compression=='ZSTD' else 'snappy')
c=duckdb.connect(); c.execute("set memory_limit='6GB'")
print('rows',c.execute(f"select count(*),count(distinct (accession,line_no)),max(line_no) from '{o}'").fetchall())
print('null key values',c.execute(f"select count(*) filter(owner_cik is null),count(*) filter(security_title is null),count(*) filter(trans_date is null),count(*) filter(code is null) from '{o}'").fetchall())
