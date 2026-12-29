"""stock_day_aggs_adj_v2: split-adjusted daily bars with the split list CHECKED AGAINST THE TAPE (quantum-data 2026-11-08: 2,028 |r_adj|>100% rows,
283 clean split-ratio jumps unadjusted, DGLY at $78k from a phantom split). v1 (build_stock_day_aggs_adj.py) is unchanged.
Split list =
  1. Polygon splits.parquet (same dedup as v1). Each split with |log ratio|>=log 1.45 is looked for on the tape within +-3 bars of its
     execution_date: an overnight open/prev-close (or close/prev-close) jump within x2.5 of 1/ratio. Found -> applied at the TAPE date
     (fixes off-by-days records). Not found while bars exist on both sides -> PHANTOM, dropped (e.g. DGLY 2025-05-07 1:20). No bars near
     the date -> applied as recorded ('unverifiable'). Smaller splits are applied as recorded. A split dated after the last bar in the
     file is left out of both outputs until its ex-date (12-29).
  2. splits_inferred.parquet confirmed rows (Alpha Vantage match), as v1.
  3. TAPE-INFERRED (REVERSE ONLY; forward misses are not inferred because crashes/spin-offs look identical): overnight jump gap=open/prev
     close (or close/prev close) snapping to a standard ratio S>=2 (within 5%, or for S>=5 within 15% when the 5-bar median close ratio also snaps within 10%),
     the 5-bar post/pre median close ratio within x1.25 of S, 20-bar median volume falling >=2x (S<5) or >=1.5x (S>=5), prev bar <=5
     calendar days back, no applied split within 7 days, test/warrant/unit/right tickers excluded. Applied at the jump with ratio 1/S.
     Research-grade and look-ahead (uses 5/20 bars after the jump): flag, not PIT.
Outputs: refdata/stock_day_aggs_adj_v2.parquet = v1 columns + split_tape_inferred (row's factor includes a tape-inferred split) +
split_phantom_dropped (a dropped Polygon split would have touched this row); refdata/splits_effective_v2.parquet = every split considered
(ticker, execution_date as recorded, applied_date, ratio, source polygon|polygon_retimed|polygon_unverifiable|polygon_small|av_confirmed|
tape_inferred|phantom_dropped, tape_jump, vol_ratio).
11-29 memory-bounded (k8s move; the whole-file pandas version peaked at 13.7 GB): the split list is built per contiguous ticker range
(ADJV2_SHARDS, default 16; stock_day_aggs_unadj is sorted by ticker, so each range reads only its row groups), every rule above being
per ticker; the factors are a per-ticker interval table and the 50M-row apply/sort/write runs in DuckDB at DUCKDB_MEM (4GB) with spill.
Same outputs as the whole-file version: rows, columns, types, row order, and bit-identical factors (same product order)."""

import os,re,numpy as np,pandas as pd,pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pcmp,duckdb
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
OUT=os.environ.get('OUT',D+'stock_day_aggs_adj_v2.parquet');SPL=os.environ.get('SPL',D+'splits_effective_v2.parquet')
U=D+'stock_day_aggs_unadj.parquet';L=np.log
# ---- 1. Polygon splits, v1 dedup (global, small)
s=pq.read_table(D+'splits.parquet').to_pandas()
s['ratio']=(s.split_to.astype(float)/s.split_from.astype(float)).round(8);s=s[s.ratio>0]
s['execution_date']=s.execution_date.astype(str)
s=s.drop_duplicates(['ticker','execution_date','ratio'])
nr=s.groupby(['ticker','execution_date']).ratio.transform('nunique')
s=s[(nr==1)&((s.ratio-1).abs()>=0.03)]
dmax=str(pcmp.max(pq.read_table(U,columns=['date']).column('date').cast(pa.string())).as_py())
s=s[s.execution_date<=dmax].reset_index(drop=True);s['opos']=np.arange(len(s))   # as v1: a split not yet executed must not adjust bars already printed (HKD 2027-01-12, quantum-lab 12-29). Steps 2 and 3 use tape jumps, so they are never ahead.
xa=pq.read_table(D+'splits_inferred.parquet').to_pandas();xa=xa[xa.confirmed]
xa=pd.DataFrame(dict(ticker=xa.ticker,execution_date=xa.execution_date.astype(str),applied_date=xa.jump_date.astype(str),ratio=(xa.split_to/xa.split_from).round(8),source='av_confirmed',tape_jump=1/xa.obs_ratio,vol_ratio=xa.vol_ratio)).reset_index(drop=True)
xa['opos']=np.arange(len(xa))
STD=np.array(sorted(set([1.5,2.5]+list(range(2,101))+[110,120,125,150,175,200,250,300,350,400,500,600,700,750,800,1000,1500,2000])),float)
tick=sorted(set(pcmp.unique(pq.read_table(U,columns=['ticker']).column('ticker')).to_pylist()))
NS=int(os.environ.get('ADJV2_SHARDS','16'));B=[None]+[tick[i*len(tick)//NS] for i in range(1,NS)]+[None]   # open ends: split rows for tickers absent from the bars still land in a shard
S1,S2,S3=[],[],[]
for k in range(NS):
    lo,hi=B[k],B[k+1]
    flt=([('ticker','>=',lo)] if lo is not None else [])+([('ticker','<',hi)] if hi is not None else [])
    d=pq.read_table(U,columns=['date','ticker','o','c','v'],filters=flt or None).to_pandas()
    d['date']=d.date.astype(str);d=d.sort_values(['ticker','date']).reset_index(drop=True)
    idx=d.groupby('ticker',sort=False).indices
    O=d.o.to_numpy(float);C=d.c.to_numpy(float);V=d.v.to_numpy(float);DT=d.date.to_numpy()
    DD=pd.to_datetime(d.date).to_numpy('datetime64[D]')
    def jumps(ii,k):   # overnight open and close ratios at bar ii[k] vs ii[k-1]
        a,b=ii[k-1],ii[k];return O[b]/C[a] if C[a]>0 else np.nan, C[b]/C[a] if C[a]>0 else np.nan
    inr=lambda z:((z.ticker>=lo) if lo is not None else True)&((z.ticker<hi) if hi is not None else True)
    ss=s[inr(s)] if (lo,hi)!=(None,None) else s
    rows=[]
    for r in ss.itertuples():
        rec=dict(ticker=r.ticker,execution_date=r.execution_date,applied_date=r.execution_date,ratio=r.ratio,source='polygon',tape_jump=np.nan,vol_ratio=np.nan,opos=r.opos)
        ii=idx.get(r.ticker)
        if abs(L(r.ratio))<L(1.45) or ii is None:rec['source']='polygon_small' if ii is not None else 'polygon_unverifiable';rows.append(rec);continue
        k0=np.searchsorted(DT[ii],r.execution_date)
        if k0<=0 or k0>=len(ii) or (DD[ii[k0]]-np.datetime64(r.execution_date)).astype(int)>10 or (np.datetime64(r.execution_date)-DD[ii[k0-1]]).astype(int)>60:
            rec['source']='polygon_unverifiable';rows.append(rec);continue
        best=None
        for kk in range(max(1,k0-3),min(len(ii),k0+4)):
            for j in jumps(ii,kk):
                if j>0:
                    e=abs(L(j*r.ratio))
                    if best is None or e<best[0]:best=(e,kk,j)
        if best and best[0]<L(2.5):   # phantom = closest tape jump >2.5x off the recorded ratio (DGLY 2025-05-07 5.6 vs 20 dropped; TTOO 59 vs 100 kept)
            rec['tape_jump']=best[2];rec['applied_date']=DT[ii[best[1]]]
            if rec['applied_date']!=r.execution_date:rec['source']='polygon_retimed'
        else:
            rec['source']='phantom_dropped';rec['tape_jump']=best[2] if best else np.nan
        rows.append(rec)
    sp=pd.DataFrame(rows,columns=['ticker','execution_date','applied_date','ratio','source','tape_jump','vol_ratio','opos'])
    # ---- 2. AV-confirmed inferred (v1 set); the exclusion is per ticker, so this shard's step-1 rows suffice
    ap=sp[sp.source!='phantom_dropped']
    x=xa[inr(xa)] if (lo,hi)!=(None,None) else xa
    x=x[~x.set_index(['ticker','applied_date']).index.isin(ap.set_index(['ticker','applied_date']).index)]
    # ---- 3. tape-inferred
    pc=np.r_[np.nan,C[:-1]];same=np.r_[False,d.ticker.to_numpy()[1:]==d.ticker.to_numpy()[:-1]]
    with np.errstate(all='ignore'):gap=np.where(same&(pc>0),O/pc,np.nan)
    gd=np.r_[0,(DD[1:]-DD[:-1]).astype(int)]
    bad=d.ticker.str.match(r'^Z[A-Z]ZZT$|.*\.|^.{4}[WRU]$|.*WS').to_numpy()
    cand=np.where(same&~bad&(gd<=5)&np.isfinite(gap)&(gap>=1.9))[0]
    tstart={t:ii[0] for t,ii in idx.items()};tend={t:ii[-1]+1 for t,ii in idx.items()}
    TK=d.ticker.to_numpy()
    applied={}
    for r in pd.concat([sp,x]).loc[lambda z:z.source!='phantom_dropped'].itertuples():applied.setdefault(r.ticker,[]).append(np.datetime64(r.applied_date))
    new=[]
    for i in cand:
        t=TK[i];a,b=tstart[t],tend[t]
        up=gap[i]>1
        if not up:continue   # forward misses not inferred: crashes/spin-offs look identical (WULF, EHTH, KAR 2019 measured)
        g=gap[i];cg=C[i]/pc[i]
        Sx=STD[np.argmin(np.abs(L(STD/g)))];eg=min(abs(L(g/Sx)),abs(L(cg/Sx)))   # open OR close gap may sit on the ratio
        if eg>L(1.15) or Sx<2:continue   # 1.5x 'reverse splits' were pumps/ticker reuse (TYC 2007, BNGO 2019)
        if Sx<5 and eg>L(1.05):continue
        pre=C[max(a,i-5):i];post=C[i:min(b,i+5)]
        if len(pre)<3 or len(post)<3:continue
        pm,qm=np.median(pre),np.median(post)
        if pm<=0 or qm<=0:continue
        ob=qm/pm if up else pm/qm
        if abs(L(ob/Sx))>L(1.25):continue
        if eg>L(1.03) and abs(L(ob/Sx))>L(1.10):continue
        vp=V[max(a,i-20):i];vq=V[i:min(b,i+20)]
        if len(vp)<5 or len(vq)<5:continue
        vr=np.median(vp)/max(np.median(vq),1.0)
        if vr<(2.0 if Sx<5 else 1.5):continue
        if any(abs((DD[i]-q).astype(int))<=7 for q in applied.get(t,[])):continue
        new.append(dict(ticker=t,execution_date=DT[i],applied_date=DT[i],ratio=round(1/Sx if up else Sx,8),source='tape_inferred',tape_jump=gap[i],vol_ratio=vr))
    S1.append(sp);S2.append(x);S3.append(pd.DataFrame(new,columns=['ticker','execution_date','applied_date','ratio','source','tape_jump','vol_ratio']))
    del d,O,C,V,DT,DD,idx
    print('shard',k,lo,len(sp),len(x),len(new),flush=True)
# global order as the whole-file version: step-1 rows in splits order, then AV rows in their order, then tape rows in (ticker, date) order; stable sort
sp=pd.concat([pd.concat(S1).sort_values('opos',kind='stable').drop(columns='opos'),
              pd.concat(S2).sort_values('opos',kind='stable').drop(columns='opos'),
              pd.concat([z for z in S3 if len(z)] or [S3[0]])],ignore_index=True)
sp=sp.sort_values(['ticker','applied_date']).reset_index(drop=True)
print('splits',sp.source.value_counts().to_dict(),flush=True)
# ---- apply: per ticker, the factor/flags are constant between consecutive distinct applied_dates (each rule is dt<applied_date)
rows=[]
for t,g in sp.groupby('ticker'):
    ads=g.applied_date.tolist();rs=g.ratio.tolist();srcs=g.source.tolist()
    cuts=['']+sorted(set(ads))
    for j,lo_ in enumerate(cuts):
        hi_=cuts[j+1] if j+1<len(cuts) else '\U0010ffff'
        ff=np.ones(1);ti=False;ph=False
        for ad,r,src in zip(ads,rs,srcs):
            m=lo_<ad
            if src=='phantom_dropped':
                ph=ph or m;continue
            ff=ff*np.where(m,1.0/r,1.0)
            if src=='tape_inferred' and m:ti=True
        rows.append((t,lo_,hi_,float(ff[0]),ti,ph))
iv=pa.table({'ticker':[r[0] for r in rows],'lo':[r[1] for r in rows],'hi':[r[2] for r in rows],'f':[r[3] for r in rows],'ti':[r[4] for r in rows],'ph':[r[5] for r in rows]})
avt=sp[sp.source=='av_confirmed'].groupby('ticker').applied_date.max()
fit=pa.table({'ticker':avt.index.astype(str).tolist(),'fi':avt.astype(str).tolist()})
sp.to_parquet(SPL+'.part',index=False);os.replace(SPL+'.part',SPL)
tmp=os.environ.get('DUCKDB_TMP','/tmp/duck');os.makedirs(tmp,exist_ok=True)
con=duckdb.connect(config={'memory_limit':os.environ.get('DUCKDB_MEM','4GB'),'threads':int(os.environ.get('DUCKDB_THREADS','2')),'temp_directory':tmp,'max_temp_directory_size':os.environ.get('DUCKDB_TMP_MAX','9GB'),'preserve_insertion_order':True})
con.register('iv',iv);con.register('fit',fit)
cols=[f.name for f in pq.read_schema(U)]
sel=', '.join(f'u."{c}"' for c in cols if c!='date')
con.execute(f"""COPY (
  SELECT CAST(u.date AS VARCHAR) AS date, {sel}, coalesce(iv.f,1.0) AS split_factor,
         coalesce(fit.fi > CAST(u.date AS VARCHAR), false) AS split_inferred,
         coalesce(iv.ti,false) AS split_tape_inferred, coalesce(iv.ph,false) AS split_phantom_dropped,
         u.o*coalesce(iv.f,1.0) AS o_adj, u.h*coalesce(iv.f,1.0) AS h_adj, u.l*coalesce(iv.f,1.0) AS l_adj,
         u.c*coalesce(iv.f,1.0) AS c_adj, u.v/coalesce(iv.f,1.0) AS v_adj
  FROM read_parquet('{U}') u
  LEFT JOIN iv ON iv.ticker=u.ticker AND CAST(u.date AS VARCHAR)>=iv.lo AND CAST(u.date AS VARCHAR)<iv.hi
  LEFT JOIN fit ON fit.ticker=u.ticker
  ORDER BY u.ticker COLLATE "binary", date COLLATE "binary"
) TO '{OUT}.part' (FORMAT PARQUET, ROW_GROUP_SIZE 1000000)""")
os.replace(OUT+'.part',OUT)
n,fr=con.execute(f"SELECT count(*), avg(CASE WHEN split_factor<>1 THEN 1.0 ELSE 0.0 END) FROM read_parquet('{OUT}')").fetchone()
print('rows',n,'adjusted_frac',round(float(fr),4),flush=True)
