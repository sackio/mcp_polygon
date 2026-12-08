#!/usr/bin/env python3
"""FRED-MD (McCracken-Ng) monthly macro panel, ALL vintages -> refdata/fred_md_vintages.parquet (long) + fred_md_tcodes.parquet.
long cols: vintage (YYYY-MM[-rev]), series, date (observation month, first of month), value, available_at (UTC). tcodes: vintage, series, tcode.
available_at: history (zip backfill, 1999-08..2026-09) = LAST DAY of the vintage month 23:59:59Z (INFERRED, conservative: real release is early in the month; FRED-MD vintage YYYY-MM holds data through YYYY-(MM-1)).
Vintages first seen by the daily run: available_at = first-seen capture time.
Sources: stlouisfed.org historical_fred-md.zip (1999-08..2014-12), historical-vintages-of-fred-md-2015-01-to-2025-12.zip, monthly/YYYY-MM-md.csv (2026+; a revised 2026-08 exists as `2026-rev-08`).
restamp (12-08, quantum-reviewer f53c96d9 -> 6f52d432): MODELLED history stamps. A regular vintage YYYY-MM is available at
 min(first-seen, end of month MM + 31 d). Evidence: live first-seen 4.74 d (2026-10) and 3.55 d (2026-11) after month end; Wayback
 current.csv digest changes bracketed at -0.07..4.69 d, 9.36..19.27 d and 25.25..28.94 d (maybe in-place revisions); the largest
 proven-absent lag is 25.25 d. Vintages before 2015 are reconstructions published later, modelled whatever the stamp. Rev vintages
 (YYYY-rev-MM) carry their own first-seen: 2026-rev-08 was in the file before the first daily capture (2026-11-04T17:46:17Z), which
 is used as its (late, safe) first-seen. A vintage already stamped at first-seen (daily capture) keeps it, because min() picks it.
In-place changes: daily fetches only vintages not yet stored, so a file changed after its first post is never written over the
 first-post rows; capturing such a change must append a new version at capture time (not implemented: none captured yet).
Usage: fred_md_vintages.py backfill <dir_with_h1.zip_h2.zip> | daily | restamp"""
import sys,os,io,re,time,zipfile,calendar,urllib.request,pandas as pd
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata')
P=os.path.join(R,'fred_md_vintages.parquet');T=os.path.join(R,'fred_md_tcodes.parquet')
B='https://www.stlouisfed.org/-/media/project/frbstl/stlouisfed/research/fred-md/monthly/'
UA={'User-Agent':'personal research ben@sack.io'}
def parse(txt,vint,avail):
    d=pd.read_csv(io.StringIO(txt),low_memory=False)
    d=d.rename(columns={d.columns[0]:'sasdate'})
    tc=d[d.sasdate.astype(str).str.lower().str.startswith('transform')].iloc[0].drop('sasdate')
    d=d[~d.sasdate.astype(str).str.lower().str.startswith('transform')]
    d=d[pd.to_datetime(d.sasdate,format='%m/%d/%Y',errors='coerce').notna()]
    d['date']=pd.to_datetime(d.sasdate,format='%m/%d/%Y').dt.to_period('M').dt.to_timestamp();d=d.drop(columns='sasdate')
    l=d.melt(id_vars='date',var_name='series',value_name='value');l['value']=pd.to_numeric(l.value,errors='coerce');l=l.dropna(subset=['value'])
    l['vintage']=vint;l['available_at']=avail
    t=pd.DataFrame({'vintage':vint,'series':tc.index,'tcode':pd.to_numeric(tc.values,errors='coerce')})
    return l[['vintage','series','date','value','available_at']],t
def mend(v):
    y,m=int(v[:4]),int(v[5:7]) if v[5:7].isdigit() else int(v.split('-')[-1]);return pd.Timestamp(y,m,calendar.monthrange(y,m)[1],23,59,59,tz='UTC')
def _append(path,new):
    # stream the existing row groups into a new file, then the new rows: memory = one row group, not the whole
    # 26M-row panel (pandas read+concat of it OOM-killed registry-regen at 3Gi on 12-02 and 12-03, massive 12-03)
    import pyarrow as pa,pyarrow.parquet as pq
    if not os.path.exists(path):
        new.to_parquet(path+'.part',index=False);os.replace(path+'.part',path);return len(new)
    pf=pq.ParquetFile(path);sc=pf.schema_arrow;n=0
    with pq.ParquetWriter(path+'.part',sc) as w:
        for i in range(pf.num_row_groups):
            g=pf.read_row_group(i);w.write_table(g);n+=g.num_rows
        t=pa.Table.from_pandas(new[sc.names],preserve_index=False).cast(sc);w.write_table(t);n+=t.num_rows
    os.replace(path+'.part',path);return n
def save(ls,ts):
    n=_append(P,pd.concat(ls,ignore_index=True));_append(T,pd.concat(ts,ignore_index=True));return n
mode=sys.argv[1]
REV_FIRST_SEEN={'2026-rev-08':pd.Timestamp('2026-11-04T17:46:17Z')}
if mode=='restamp':
    import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
    pf=pq.ParquetFile(P);sc=pf.schema_arrow;ai=sc.get_field_index('available_at');vi=sc.get_field_index('vintage');ty=sc.field('available_at').type
    vs=pq.read_table(P,columns=['vintage','available_at']).group_by('vintage').aggregate([('available_at','min')]).to_pandas()
    new={}
    for v,a in zip(vs.vintage,vs.available_at_min):
        a=pd.Timestamp(a)
        if 'rev' in v: new[v]=REV_FIRST_SEEN[v] if v in REV_FIRST_SEEN else a
        else:
            b=mend(v).normalize()+pd.Timedelta(days=31)   # month end 00:00 + 31 d (mend is 23:59:59 of the last day)
            b=b+pd.Timedelta(days=1)-pd.Timedelta(seconds=1)
            new[v]=a if a!=mend(v) else min(a,b) if a>b else b
    n=0
    with pq.ParquetWriter(P+'.part',sc) as w:
        for i in range(pf.num_row_groups):
            g=pf.read_row_group(i);vv=g.column(vi).to_pylist()
            col=pa.array([new[x] for x in vv],type=ty)
            g=g.set_column(ai,sc.field('available_at'),col);w.write_table(g);n+=g.num_rows
    os.replace(P+'.part',P)
    import json;print('restamped rows',n,json.dumps({k:str(v) for k,v in sorted(new.items())[-6:]}),'first',str(min(new.values())))
    sys.exit(0)
if mode=='backfill':
    ls=[];ts=[]
    for z in('h1.zip','h2.zip'):
        zf=zipfile.ZipFile(os.path.join(sys.argv[2],z))
        for n in sorted(zf.namelist()):
            m=re.search(r'(\d{4})[-m](\d{2})\.csv$',n)
            if not m:continue
            v=m.group(1)+'-'+m.group(2);l,t=parse(zf.read(n).decode('latin-1'),v,mend(v));ls.append(l);ts.append(t)
    done={x for l in ls for x in l.vintage.unique()}
    for y in(2026,):
        for mm in range(1,13):
            for name in(f'{y}-{mm:02d}',f'{y}-rev-{mm:02d}'):
                try:txt=urllib.request.urlopen(urllib.request.Request(B+name+'-md.csv',headers=UA),timeout=60).read().decode('latin-1')
                except Exception:continue
                if not txt.startswith('sasdate'):continue
                v=name;l,t=parse(txt,v,mend(name));ls.append(l);ts.append(t);time.sleep(1)
    print('vintages',len({x for l in ls for x in l.vintage.unique()}),'rows',save(ls,ts))
else:
    import pyarrow.parquet as _pq;have=set(_pq.read_table(P,columns=['vintage']).column('vintage').unique().to_pylist()) if os.path.exists(P) else set()
    now=pd.Timestamp.now(tz='UTC').floor('s');y,m=now.year,now.month
    cand=[f'{y}-{m:02d}',f'{y}-rev-{m:02d}']+([f'{y if m>1 else y-1}-{(m-1) or 12:02d}',f'{y if m>1 else y-1}-rev-{(m-1) or 12:02d}'])
    ls=[];ts=[]
    for name in cand:
        if name in have:continue
        try:txt=urllib.request.urlopen(urllib.request.Request(B+name+'-md.csv',headers=UA),timeout=60).read().decode('latin-1')
        except Exception:continue
        if not txt.startswith('sasdate'):continue
        l,t=parse(txt,name,now);ls.append(l);ts.append(t)
    print('new vintages',[l.vintage.iloc[0] for l in ls],'rows',save(ls,ts) if ls else len(have))
