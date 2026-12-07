#!/usr/bin/env python3
"""Recover the CIK that held a ticker at a month-end snap for rows the CIK gate nulled (navigator-8 8e6a2995). Candidate = an EDGAR CIK whose name
(current or former, sec_cik_names.parquet, valid within 93 days of the snap) is a token prefix of the snap name covering >= half its tokens
(security descriptors dropped), with filings around the snap (first <= snap+31d, last >= snap-120d, >= 5 filings). Fill on a unique candidate, or
one with >= 5x the filings of the next (dominant). Usage: cik_recover.py OUT.tsv"""
import pandas as pd, numpy as np, re, sys, pyarrow.dataset as ds
G='/mnt/nas/data/code/forks/mcp_polygon/data/registry/gens/stage-tsm/snap_before_first_edgar.tsv'
REF='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
O='/mnt/overflow/massive/sec_first_filing/'
g=pd.read_csv(G,sep='\t',dtype={'cik':str}); g['snap']=pd.to_datetime(g.snap)
sn=pd.read_parquet(REF+'ticker_snapshots_monthend.parquet',columns=['snap','ticker','name']); sn['snap']=pd.to_datetime(sn.snap)
g=g.merge(sn,on=['snap','ticker'],how='left')
SUF={'INC','CO','CORP','LTD','PLC','LP','LLC','THE','COMPANY','CORPORATION','INCORPORATED','LIMITED','HOLDING','HOLDINGS','GROUP','SA','NV','AG','TRUST','DE','NEW','CL','A','B','COM','SHS','CLASS','COMMON','STOCK','ORD','ADR','SPONSORED','N','V'}
def core(s):
    if not isinstance(s,str): return None
    s=s.upper(); s=re.sub(r'/[A-Z]{2,3}/?\s*$','',s); s=re.sub(r'\(THE\)','',s); s=s.replace('&',' AND ')
    t=[w for w in re.sub(r'[^A-Z0-9 ]',' ',s).split() if w]
    while t and t[-1] in SUF: t.pop()
    while t and t[0]=='THE': t.pop(0)
    return ' '.join(t) or None
n=pd.read_parquet(O+'sec_cik_names.parquet'); f=pd.read_parquet(O+'sec_first_filing.parquet',columns=['cik','first_filing_date','last_filing_date'])
n['core']=n.name.map(core); n=n[n.core.notna()]
n['nf']=pd.to_datetime(n.name_from,errors='coerce'); n['nt']=pd.to_datetime(n.name_to,errors='coerce')
lastto=n[n.kind=='former'].groupby('cik').nt.max(); cur=n.kind=='current'
n.loc[cur,'nf']=n.loc[cur,'cik'].map(lastto); n.loc[cur,'nt']=pd.Timestamp('2100-01-01')
n['nf']=n.nf.fillna(pd.Timestamp('1900-01-01')); n['nt']=n.nt.fillna(pd.Timestamp('2100-01-01'))
n=n.merge(f,on='cik'); n['ff']=pd.to_datetime(n.first_filing_date); n['lf']=pd.to_datetime(n.last_filing_date)
n['k2']=n.core.str.split().str[:2].str.join(' ')
f2=pd.read_parquet(O+'sec_first_filing.parquet',columns=['cik','n_filings']); n=n.merge(f2,on='cik')
byk={k:v for k,v in n.groupby('k2')}
W=pd.Timedelta(days=93)
DESC={'COMMON','COM','STK','STOCK','SER','SERIES','CLASS','CL','A','B','C','SHS','SH','ADR','ADS','SPONSORED','AMERICAN','DEPOSITARY','DEPOSITORY','DEP','SHARES','WTS','WT','WARRANT','WARRANTS','UNIT','UNITS','NEW','ORDINARY','ORD','PAR','VALUE','USD','VOTING','REDEEMABLE','PFD','PREFERRED'}
def score_core(nm):
    if not isinstance(nm,str): return None
    pre=nm.split('-')[0] if '-' in nm and len(re.sub(r'[^A-Za-z ]',' ',nm.split('-')[0]).split())>=2 else nm
    c=core(pre)
    return ' '.join(w for w in (c or '').split() if w not in DESC) or c
g['core']=g.name.map(score_core); g['gcik']=g.cik.astype(str).str.lstrip('0').astype(int)
res=[]
for r in g.itertuples():
    c=r.core
    if c is None: res.append((None,'no snap name',0)); continue
    toks=c.split(); cand=byk.get(' '.join(toks[:2]))
    if cand is None: res.append((None,'no EDGAR name match',0)); continue
    # EDGAR core must be a token prefix of the snap core (vendor names append security descriptors); a 1-token EDGAR core only on full equality
    ok=cand.core.map(lambda e: (e==c) or (len(e.split())>=2 and toks[:len(e.split())]==e.split() and len(e.split())>=0.5*len(toks)))
    m=cand[ok&(cand.cik!=r.gcik)&(cand.nf-W<=r.snap)&(r.snap<=cand.nt+W)&(cand.ff<=r.snap+pd.Timedelta(days=31))&(cand.lf>=r.snap-pd.Timedelta(days=120))&(cand.n_filings>=5)]
    u=m.groupby('cik').n_filings.max().sort_values(ascending=False)
    if len(u)==1: res.append((int(u.index[0]),'unique',1))
    elif len(u)>1 and u.iloc[0]>=5*u.iloc[1]: res.append((int(u.index[0]),'dominant',len(u)))
    else: res.append((None,'ambiguous' if len(u)>1 else 'no CIK in window',len(u)))
g[['rec_cik','rec_how','n_cand']]=pd.DataFrame(res,index=g.index)
g['rec_cik']=g.rec_cik.map(lambda x: None if pd.isna(x) else '%010d'%int(x))
# bars in snap month + dollar volume
mo=g.snap.dt.to_period('M')
b=ds.dataset(REF+'stock_day_aggs_adj.parquet').to_table(columns=['date','ticker','c','v'],filter=ds.field('ticker').isin(sorted(set(g.ticker)))).to_pandas()
b['m']=pd.to_datetime(b.date).dt.to_period('M'); b['dv']=b.c*b.v
dv=b.groupby(['ticker','m']).dv.sum()
g['m']=mo; g=g.join(dv,on=['ticker','m']); g['bar_month']=g.dv.notna()
g.drop(columns=['m']).to_csv(sys.argv[1],sep='\t',index=False)
print('gated rows',len(g),'recovered',int(g.rec_cik.notna().sum()),'still null',int(g.rec_cik.isna().sum()))
print(g.rec_how.value_counts().to_string())
nul=g[g.rec_cik.isna()]
print('still null with a bar that month',int(nul.bar_month.sum()),'tickers',nul[nul.bar_month].ticker.nunique())
print('recovered tickers',g[g.rec_cik.notna()].ticker.nunique(),'of',g.ticker.nunique())
print(g[(g.ticker=='DIS')][['snap','name','rec_cik','rec_how']].head(3).to_string())
t=nul[nul.bar_month].sort_values('dv',ascending=False).drop_duplicates('ticker').head(20)
print(t[['snap','ticker','name','cik','rec_how','n_cand','dv']].to_string())
