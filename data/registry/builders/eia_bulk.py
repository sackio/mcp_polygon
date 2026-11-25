"""EIA bulk series (PET,NG,STEO,TOTAL) -> refdata/eia_series_values.parquet (latest vintage, long), eia_series_meta.parquet,
eia_vintages.parquet (append-only: every new/changed (series,period) with captured_at = run time, first capture 2026-10-15).
available_at (only where the release rule is known, else null): weekly petroleum (series PET.W*, f=W): period(Fri)+5d 10:30 ET (Wed);
weekly gas storage (NG.NW2*, f=W): period(Fri)+6d 10:30 ET (Thu). INFERRED from apis' stated schedule; holiday weeks release later.
History before 2026-10-15 is latest vintage only (EIA bulk overwrites revisions); use eia_vintages.captured_at for PIT from that date."""
import os,io,json,zipfile,requests,pandas as pd,numpy as np
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
H={'User-Agent':'ben@sack.io research'}
rows=[];meta=[]
for ds in('PET','NG','STEO','TOTAL'):
    c=requests.get(f'https://www.eia.gov/opendata/bulk/{ds}.zip',headers=H,timeout=600).content
    z=zipfile.ZipFile(io.BytesIO(c));f=z.open(z.namelist()[0])
    for l in f:
        try:j=json.loads(l)
        except Exception:continue
        if 'data' not in j or 'series_id' not in j:continue
        meta.append((ds,j['series_id'],j.get('name'),j.get('units'),j.get('f'),j.get('start'),j.get('end'),j.get('last_updated'),j.get('geography'),j.get('iso3166')))
        sid=j['series_id'];lu=j.get('last_updated')
        for p,v in j['data']:rows.append((ds,sid,p,v,lu))
    print(ds,len(rows),flush=True)
m=pd.DataFrame(meta,columns=['dataset','series_id','name','units','f','start','end','last_updated','geography','iso3166'])
v=pd.DataFrame(rows,columns=['dataset','series_id','period','value','series_last_updated'])
v['value']=pd.to_numeric(v.value,errors='coerce')
del rows
f=v.series_id.map(m.drop_duplicates('series_id').set_index('series_id').f)
per=pd.to_datetime(v.period.where(v.period.str.len()==8),format='%Y%m%d',errors='coerce')
wk=(f=='W')&per.notna()
off=np.where(v.series_id.str.startswith('PET.W'),5,np.where(v.series_id.str.startswith('NG.NW2'),6,-1))
av=per+pd.to_timedelta(np.where(wk,off,0),unit='D')+pd.Timedelta(hours=10,minutes=30)
ok=wk&(off>0)
v['available_at']=pd.NaT
v.loc[ok,'available_at']=av[ok].dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
v['captured_at']=pd.Timestamp.now('UTC')
vp=R+'eia_series_values.parquet';ip=R+'eia_vintages.parquet'
if os.path.exists(vp):
    o=pd.read_parquet(vp,columns=['series_id','period','value'])
    mm=v[['series_id','period','value']].merge(o,on=['series_id','period'],how='left',suffixes=('','_o'),indicator=True)
    chg=(mm._merge=='left_only')|(mm.value.ne(mm.value_o)&~(mm.value.isna()&mm.value_o.isna()))
    new=v[chg.values]
    if len(new):
        new=new[['dataset','series_id','period','value','series_last_updated','captured_at']]
        if os.path.exists(ip):new=pd.concat([pd.read_parquet(ip),new],ignore_index=True)
        new.to_parquet(ip+'.part',index=False);os.replace(ip+'.part',ip)
    else: open(ip+'.checked','a').close(); os.utime(ip+'.checked')   # 11-25: truncating an empty file does not move mtime on the NAS   # ran OK, nothing new: catalog reads .checked mtime as freshness
    print('changed',int(chg.sum()))
else:
    v[['dataset','series_id','period','value','series_last_updated','captured_at']].to_parquet(ip,index=False)  # baseline capture
v=v.drop(columns=['captured_at'])
v.to_parquet(vp+'.part',index=False);os.replace(vp+'.part',vp)
m.to_parquet(R+'eia_series_meta.parquet',index=False)
print('series',len(m),'values',len(v),'weekly_with_available_at',int(ok.sum()))
