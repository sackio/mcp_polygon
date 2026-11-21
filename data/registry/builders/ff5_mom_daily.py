#!/usr/bin/env python3
"""ff5_mom_daily: Ken French daily FF5 (2x3) + momentum -> refdata/ff5_mom_daily.parquet (d, mkt_rf, smb, hml, rmw, cma, rf, mom; decimals).
Was hand-built once (ended 2026-07-31); builder added 2026-11-21. French re-publishes the WHOLE history monthly (~1 month lag) and
revises old values in the 4th decimal, so this file holds latest values only and is rewritten in full.
Refuses to write if the new file is shorter than the old or the join drops rows."""
import io,os,zipfile,requests,pandas as pd
OUT='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/ff5_mom_daily.parquet'
B='https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/'
def daily(zipname):
    r=requests.get(B+zipname,timeout=120,headers={'User-Agent':'Mozilla/5.0'});r.raise_for_status()
    z=zipfile.ZipFile(io.BytesIO(r.content));txt=z.read(z.namelist()[0]).decode('latin-1').splitlines()
    i=next(k for k,l in enumerate(txt) if l.strip() and l.split(',')[0].strip()=='' and len(l.split(','))>1)
    rows=[]
    for l in txt[i+1:]:
        p=[x.strip() for x in l.split(',')]
        if len(p)<2 or not (p[0].isdigit() and len(p[0])==8): break
        rows.append(p)
    cols=[c.strip() for c in txt[i].split(',')][1:]
    d=pd.DataFrame([r[1:] for r in rows],columns=cols,index=pd.to_datetime([r[0] for r in rows],format='%Y%m%d')).astype(float)/100
    return d
f=daily('F-F_Research_Data_5_Factors_2x3_daily_CSV.zip');m=daily('F-F_Momentum_Factor_daily_CSV.zip')
j=f.join(m,how='outer')   # outer, as the hand-built file was: Mom starts 1926-11, FF5 1963-07
if j['mkt_rf' if 'mkt_rf' in j else 'Mkt-RF'].notna().sum()<len(f)-5: raise SystemExit('ff5_mom: join lost FF5 days')
j.columns=[{'Mkt-RF':'mkt_rf','SMB':'smb','HML':'hml','RMW':'rmw','CMA':'cma','RF':'rf','Mom':'mom'}.get(c,c.lower()) for c in j.columns]
j=j[['mkt_rf','smb','hml','rmw','cma','rf','mom']].rename_axis('d').reset_index();j['d']=j['d'].dt.date.astype(str)
if os.path.exists(OUT):
    o=pd.read_parquet(OUT)
    if len(j)<len(o): raise SystemExit(f'ff5_mom: {len(j)} rows < existing {len(o)}; not written')
    j['d']=j['d'].astype(o['d'].dtype) if o['d'].dtype!=object else j['d']
j.to_parquet(OUT+'.part',index=False);os.replace(OUT+'.part',OUT)
print(f'ff5_mom: {len(j)} rows {j.d.min()}..{j.d.max()}')
