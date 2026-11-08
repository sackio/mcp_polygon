"""stock_day_aggs_adj_v2: split-adjusted daily bars with the split list CHECKED AGAINST THE TAPE (quantum-data 2026-11-08: 2,028 |r_adj|>100% rows,
283 clean split-ratio jumps unadjusted, DGLY at $78k from a phantom split). v1 (build_stock_day_aggs_adj.py) is unchanged.
Split list =
  1. Polygon splits.parquet (same dedup as v1). Each split with |log ratio|>=log 1.45 is looked for on the tape within +-3 bars of its
     execution_date: an overnight open/prev-close (or close/prev-close) jump within x2.5 of 1/ratio. Found -> applied at the TAPE date
     (fixes off-by-days records). Not found while bars exist on both sides -> PHANTOM, dropped (e.g. DGLY 2025-05-07 1:20). No bars near
     the date -> applied as recorded ('unverifiable'). Smaller splits are applied as recorded.
  2. splits_inferred.parquet confirmed rows (Alpha Vantage match), as v1.
  3. TAPE-INFERRED (REVERSE ONLY; forward misses are not inferred because crashes/spin-offs look identical): overnight jump gap=open/prev
     close (or close/prev close) snapping to a standard ratio S>=2 (within 5%, or for S>=5 within 15% when the 5-bar median close ratio also snaps within 10%),
     the 5-bar post/pre median close ratio within x1.25 of S, 20-bar median volume falling >=2x (S<5) or >=1.5x (S>=5), prev bar <=5
     calendar days back, no applied split within 7 days, test/warrant/unit/right tickers excluded. Applied at the jump with ratio 1/S.
     Research-grade and look-ahead (uses 5/20 bars after the jump): flag, not PIT.
Outputs: refdata/stock_day_aggs_adj_v2.parquet = v1 columns + split_tape_inferred (row's factor includes a tape-inferred split) +
split_phantom_dropped (a dropped Polygon split would have touched this row); refdata/splits_effective_v2.parquet = every split considered
(ticker, execution_date as recorded, applied_date, ratio, source polygon|polygon_retimed|polygon_unverifiable|polygon_small|av_confirmed|
tape_inferred|phantom_dropped, tape_jump, vol_ratio)."""
import os,re,numpy as np,pandas as pd,pyarrow.parquet as pq
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
OUT=os.environ.get('OUT',D+'stock_day_aggs_adj_v2.parquet');SPL=os.environ.get('SPL',D+'splits_effective_v2.parquet')
d=pq.read_table(D+'stock_day_aggs_unadj.parquet').to_pandas()
d['date']=d.date.astype(str);d=d.sort_values(['ticker','date']).reset_index(drop=True)
idx=d.groupby('ticker',sort=False).indices
O=d.o.to_numpy(float);C=d.c.to_numpy(float);V=d.v.to_numpy(float);DT=d.date.to_numpy()
DD=pd.to_datetime(d.date).to_numpy('datetime64[D]')
L=np.log
# ---- 1. Polygon splits, v1 dedup
s=pq.read_table(D+'splits.parquet').to_pandas()
s['ratio']=(s.split_to.astype(float)/s.split_from.astype(float)).round(8);s=s[s.ratio>0]
s['execution_date']=s.execution_date.astype(str)
s=s.drop_duplicates(['ticker','execution_date','ratio'])
nr=s.groupby(['ticker','execution_date']).ratio.transform('nunique')
s=s[(nr==1)&((s.ratio-1).abs()>=0.03)]
def jumps(ii,k):   # overnight open and close ratios at bar ii[k] vs ii[k-1]
    a,b=ii[k-1],ii[k];return O[b]/C[a] if C[a]>0 else np.nan, C[b]/C[a] if C[a]>0 else np.nan
rows=[]
for r in s.itertuples():
    rec=dict(ticker=r.ticker,execution_date=r.execution_date,applied_date=r.execution_date,ratio=r.ratio,source='polygon',tape_jump=np.nan,vol_ratio=np.nan)
    ii=idx.get(r.ticker)
    if abs(L(r.ratio))<L(1.45) or ii is None:rec['source']='polygon_small' if ii is not None else 'polygon_unverifiable';rows.append(rec);continue
    k0=np.searchsorted(DT[ii],r.execution_date)
    if k0<=0 or k0>=len(ii) or (DD[ii[k0]]-np.datetime64(r.execution_date)).astype(int)>10 or (np.datetime64(r.execution_date)-DD[ii[k0-1]]).astype(int)>60:
        rec['source']='polygon_unverifiable';rows.append(rec);continue
    best=None
    for k in range(max(1,k0-3),min(len(ii),k0+4)):
        for j in jumps(ii,k):
            if j>0:
                e=abs(L(j*r.ratio))
                if best is None or e<best[0]:best=(e,k,j)
    if best and best[0]<L(2.5):   # phantom = closest tape jump >2.5x off the recorded ratio (DGLY 2025-05-07 5.6 vs 20 dropped; TTOO 59 vs 100 kept)
        rec['tape_jump']=best[2];rec['applied_date']=DT[ii[best[1]]]
        if rec['applied_date']!=r.execution_date:rec['source']='polygon_retimed'
    else:
        rec['source']='phantom_dropped';rec['tape_jump']=best[2] if best else np.nan
    rows.append(rec)
sp=pd.DataFrame(rows)
# ---- 2. AV-confirmed inferred (v1 set)
x=pq.read_table(D+'splits_inferred.parquet').to_pandas();x=x[x.confirmed]
x=pd.DataFrame(dict(ticker=x.ticker,execution_date=x.execution_date.astype(str),applied_date=x.jump_date.astype(str),ratio=(x.split_to/x.split_from).round(8),source='av_confirmed',tape_jump=1/x.obs_ratio,vol_ratio=x.vol_ratio))
ap=sp[sp.source!='phantom_dropped']
x=x[~x.set_index(['ticker','applied_date']).index.isin(ap.set_index(['ticker','applied_date']).index)]
sp=pd.concat([sp,x],ignore_index=True)
# ---- 3. tape-inferred
STD=np.array(sorted(set([1.5,2.5]+list(range(2,101))+[110,120,125,150,175,200,250,300,350,400,500,600,700,750,800,1000,1500,2000])),float)
pc=np.r_[np.nan,C[:-1]];same=np.r_[False,d.ticker.to_numpy()[1:]==d.ticker.to_numpy()[:-1]]
with np.errstate(all='ignore'):gap=np.where(same&(pc>0),O/pc,np.nan)
gd=np.r_[0,(DD[1:]-DD[:-1]).astype(int)]
bad=d.ticker.str.match(r'^Z[A-Z]ZZT$|.*\.|^.{4}[WRU]$|.*WS').to_numpy()
cand=np.where(same&~bad&(gd<=5)&np.isfinite(gap)&(gap>=1.9))[0]
tstart={t:ii[0] for t,ii in idx.items()};tend={t:ii[-1]+1 for t,ii in idx.items()}
TK=d.ticker.to_numpy()
applied={}
for r in sp[sp.source!='phantom_dropped'].itertuples():applied.setdefault(r.ticker,[]).append(np.datetime64(r.applied_date))
new=[]
for i in cand:
    t=TK[i];a,b=tstart[t],tend[t]
    up=gap[i]>1
    if not up:continue   # forward misses not inferred: crashes/spin-offs look identical (WULF, EHTH, KAR 2019 measured)
    g=gap[i];cg=C[i]/pc[i]
    S=STD[np.argmin(np.abs(L(STD/g)))];eg=min(abs(L(g/S)),abs(L(cg/S)))   # open OR close gap may sit on the ratio
    if eg>L(1.15) or S<2:continue   # 1.5x 'reverse splits' were pumps/ticker reuse (TYC 2007, BNGO 2019)
    if S<5 and eg>L(1.05):continue
    pre=C[max(a,i-5):i];post=C[i:min(b,i+5)]
    if len(pre)<3 or len(post)<3:continue
    pm,qm=np.median(pre),np.median(post)
    if pm<=0 or qm<=0:continue
    ob=qm/pm if up else pm/qm
    if abs(L(ob/S))>L(1.25):continue
    if eg>L(1.03) and abs(L(ob/S))>L(1.10):continue
    vp=V[max(a,i-20):i];vq=V[i:min(b,i+20)]
    if len(vp)<5 or len(vq)<5:continue
    vr=np.median(vp)/max(np.median(vq),1.0)
    if vr<(2.0 if S<5 else 1.5):continue
    if any(abs((DD[i]-q).astype(int))<=7 for q in applied.get(t,[])):continue
    new.append(dict(ticker=t,execution_date=DT[i],applied_date=DT[i],ratio=round(1/S if up else S,8),source='tape_inferred',tape_jump=gap[i],vol_ratio=vr))
sp=pd.concat([sp,pd.DataFrame(new)],ignore_index=True).sort_values(['ticker','applied_date']).reset_index(drop=True)
print('splits',sp.source.value_counts().to_dict(),flush=True)
# ---- apply
f=np.ones(len(d));ti=np.zeros(len(d),bool);ph=np.zeros(len(d),bool)
for t,g in sp.groupby('ticker'):
    ii=idx.get(t)
    if ii is None:continue
    dt=DT[ii];ff=np.ones(len(ii))
    for ad,r,src in zip(g.applied_date,g.ratio,g.source):
        m=dt<ad
        if src=='phantom_dropped':ph[ii[m]]=True;continue
        ff=ff*np.where(m,1.0/r,1.0)
        if src=='tape_inferred':ti[ii[m]]=True
    f[ii]=ff
avt=sp[sp.source=='av_confirmed'].groupby('ticker').applied_date.max()
d['split_factor']=f
d['split_inferred']=d.ticker.map(avt).fillna('').gt(d.date)
d['split_tape_inferred']=ti;d['split_phantom_dropped']=ph
for c in ('o','h','l','c'):d[c+'_adj']=d[c]*d.split_factor
d['v_adj']=d.v/d.split_factor
sp.to_parquet(SPL+'.part',index=False);os.replace(SPL+'.part',SPL)
d.to_parquet(OUT+'.part',index=False);os.replace(OUT+'.part',OUT)
print('rows',len(d),'adjusted_frac',round(float((d.split_factor!=1).mean()),4),flush=True)
