import pandas as pd, pyarrow.parquet as pq, pyarrow.dataset as ds, datetime as dt
S=pd.read_parquet('refdata/ticker_snapshots_monthend.parquet',columns=['snap','ticker','active_flag','delisted_utc'])
S['snap']=pd.to_datetime(S.snap)
A=ds.dataset('refdata/stock_day_aggs_unadj.parquet')
first=A.to_table(columns=['ticker','date']).to_pandas()
first['date']=pd.to_datetime(first.date)
fp=first.groupby('ticker').date.min()
snaps=sorted(s for s in S.snap.unique() if 2019<=s.year<=2026 and s.month in (2,6,10))
print('snap n_active n_print5 snapActive_noPrint5 print5_missingFromSnap print5_missing_any early(active, first print after snap)')
tot={'a':0,'b':0,'c':0,'e':0,'n':0}
for s in snaps:
  x=S[S.snap==s]; act=set(x[x.active_flag==True].ticker); allt=set(x.ticker)
  w=first[(first.date<=s)&(first.date>s-pd.Timedelta(days=8))]; p=set(w.ticker)
  a=act-p; b=p-act; c=p-allt
  early=[t for t in act if t in fp.index and fp[t]>s+pd.Timedelta(days=5)]
  print(s.date(),len(act),len(p),len(a),len(b),len(c),len(early), sorted(c)[:6], sorted(early)[:6])
  tot['a']+=len(a);tot['b']+=len(b);tot['c']+=len(c);tot['e']+=len(early);tot['n']+=len(p)
print(len(snaps),tot)

print('--- early detail')
C=pd.read_parquet('refdata/ticker_snapshots_monthend.parquet',columns=['snap','ticker','cik','name']);C['snap']=pd.to_datetime(C.snap)
for s in snaps:
  x=S[S.snap==s]; act=set(x[x.active_flag==True].ticker)
  wk=set(first[(first.date<=s)&(first.date>s-pd.Timedelta(days=8))].ticker)
  cs=C[C.snap==s].set_index('ticker')
  for t in sorted(act):
    if t in fp.index and fp[t]>s+pd.Timedelta(days=5):
      r=cs.loc[t]; cik=r.cik
      sib=sorted(set(cs[(cs.cik==cik)].index)-{t}) if pd.notna(cik) else []
      print(s.date(),t,'first_print',fp[t].date(),'cik',cik,'same-cik printing that week',[u for u in sib if u in wk],'|',str(r['name'])[:40])

