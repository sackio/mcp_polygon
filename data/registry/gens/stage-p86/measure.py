import pandas as pd, pyarrow.parquet as pq
S='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_snapshots/benzinga_earnings_full/'
cap=pd.read_csv(S+'_captures.tsv',sep='\t'); cap['capture_at']=pd.to_datetime(cap.capture_at,utc=True)
fr=[]
for _,r in cap.iterrows():
    t=pq.read_table(S+r.file,columns=['benzinga_id','date','time','actual_eps'],filters=[('date','>=','2026-11-10')]).to_pandas(); t['cap']=r.capture_at; fr.append(t)
a=pd.concat(fr)
nn=a[a.actual_eps.notna()].groupby('benzinga_id').cap.min(); ln=a[a.actual_eps.isna()].groupby('benzinga_id').cap.max()
d=pd.concat([nn.rename('nn'),ln.rename('ln')],axis=1).dropna(); d=d[(d.ln<d.nn)&(d.ln>=cap.capture_at.min())]
live=pd.read_parquet('/mnt/nas/data/code/forks/mcp_polygon/data/refdata/benzinga_earnings_full.parquet',columns=['benzinga_id','last_updated','date','time'])
live=live.drop_duplicates('benzinga_id',keep='last').set_index('benzinga_id')
d=d.join(live,how='inner'); lu=pd.to_datetime(d.last_updated,utc=True)
tm=d.time.where(d.time.notna()&(d.time.astype(str).str.len()>=5),'23:59:59').astype(str)
ev=pd.to_datetime(d.date+' '+tm).dt.tz_localize('America/New_York',ambiguous='NaT',nonexistent='shift_forward').dt.tz_convert('UTC')
for off in (9900,52500):
    v=pd.concat([ev,lu+pd.Timedelta(seconds=off)],axis=1).max(axis=1)
    print(off,'n',len(d),'visible<=last_null (certain leak)',int((v<=d.ln).sum()),'visible<first_nn (possible leak)',int((v<d.nn).sum()))
v0=ev; print('current rule (date+time): certain leak',int((v0<=d.ln).sum()),'possible',int((v0<d.nn).sum()))
