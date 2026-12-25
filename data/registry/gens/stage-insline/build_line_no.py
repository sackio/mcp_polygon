"""One-off: add line_no (position in the filing, from 1, in file order) to sec_insider_nonderiv.parquet and drop the second copy of a filing listed on two days.
python3 build_line_no.py <in> <out>"""
import sys,duckdb,pyarrow as pa,pyarrow.parquet as pq,numpy as np,pandas as pd
i,o=sys.argv[1:3]; t=pq.read_table(i); assert 'line_no' not in t.column_names
k=pd.DataFrame({'a':t['accession'].to_pandas(),'f':t['filed'].to_pandas()})
keep=(k.f==k.groupby('a').f.transform('min')).to_numpy(); print('rows',len(k),'dropped as a later copy',int((~keep).sum()),k.a[~keep].unique().tolist())
n=(k[keep].groupby('a').cumcount()+1).astype('int32').to_numpy()
u=t.filter(pa.array(keep)).append_column(pa.field('line_no',pa.int32()),pa.array(n))
# dates.tsv: lots whose dates came as 2026-03-25-05:00 and were stored null (trans_date from EDGAR's page, period_of_report from the vendor's Form 4 rows)
import os; x=pd.read_csv(os.path.join(os.path.dirname(os.path.abspath(__file__)),'dates.tsv'),sep='\t',parse_dates=['trans_date','period_of_report']).set_index(['accession','line_no'])
ix=pd.MultiIndex.from_arrays([k.a[keep].to_numpy(),n]); at=ix.get_indexer(x.index); assert (at>=0).all()
for col in ('trans_date','period_of_report'):
    j=u.schema.get_field_index(col); v=u[col].to_pandas(); was=v.iloc[at]; new=x[col].to_numpy(); assert (was.isna()|(was.to_numpy()==new)).all(); print(col,'filled',int(was.isna().sum())); v.iloc[at]=new
    u=u.set_column(j,u.schema.field(col),pa.array(v,type=u.schema.field(col).type))
pq.write_table(u,o,row_group_size=1_048_576,compression='zstd' if pq.ParquetFile(i).metadata.row_group(0).column(0).compression=='ZSTD' else 'snappy')
c=duckdb.connect(); c.execute("set memory_limit='6GB'")
print('rows',c.execute(f"select count(*),count(distinct (accession,line_no)),max(line_no) from '{o}'").fetchall())
print('null key values',c.execute(f"select count(*) filter(owner_cik is null),count(*) filter(security_title is null),count(*) filter(trans_date is null),count(*) filter(code is null) from '{o}'").fetchall())
