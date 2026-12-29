"""stock_day_aggs_adj_v2: a split dated after the last bar changes nothing; on its ex-date it is applied; past splits stay applied.
Runs the real builder on a small folder. Also proves the check bites: the same builder without its ex-date line must fail."""
import os,subprocess,sys,tempfile,pandas as pd
H=os.path.dirname(os.path.abspath(__file__));B=os.path.join(H,'..','builders','stock_day_aggs_adj_v2.py')
SRC=open(B).read();LINE='s=s[s.execution_date<=dmax]';assert SRC.count(LINE)==1
def run(last,src=SRC):
    t=tempfile.mkdtemp()+'/';days=[str(x.date()) for x in pd.bdate_range('2026-11-02',last)]
    def bars(k,px):return pd.DataFrame(dict(date=days,ticker=k,o=[px(x) for x in days],h=[px(x) for x in days],l=[px(x) for x in days],c=[px(x) for x in days],v=1e6,transactions=10))
    pd.concat([bars('FUT',lambda x:0.40 if x<'2027-01-12' else 80.0),bars('PST',lambda x:1.0 if x<'2026-12-01' else 10.0),bars('SML',lambda x:5.0)]).to_parquet(t+'stock_day_aggs_unadj.parquet',index=False)
    pd.DataFrame([('FUT','2027-01-12',200.,1.,'a'),('PST','2026-12-01',10.,1.,'b'),('SML','2027-01-12',11.,10.,'c')],columns=['ticker','execution_date','split_from','split_to','id']).to_parquet(t+'splits.parquet',index=False)
    pd.DataFrame(dict(ticker=['X'],execution_date=['2020-01-02'],jump_date=['2020-01-02'],split_from=[2.],split_to=[1.],obs_ratio=[2.],vol_ratio=[1.],gap_days=[1],confirmed=[False],av_date=['2020-01-02'])).to_parquet(t+'splits_inferred.parquet',index=False)
    import re;s2=re.sub(r"^D='[^']+'","D=%r"%t,src,flags=re.M);assert s2!=src
    open(t+'b.py','w').write(s2)
    r=subprocess.run([sys.executable,t+'b.py'],capture_output=True,text=True,env={**os.environ,'ADJV2_SHARDS':'1','DUCKDB_TMP':t+'duck','OUT':t+'out.parquet','SPL':t+'spl.parquet'});assert r.returncode==0,r.stderr[-1500:]
    d=pd.read_parquet(t+'out.parquet').set_index(['ticker','date']);return d,pd.read_parquet(t+'spl.parquet'),days
d,sp,days=run('2026-12-28');n=days[-1]
assert d.loc[('FUT',n)].split_factor==1 and abs(d.loc[('FUT',n)].c_adj-0.40)<1e-9 and d.loc[('FUT',n)].v_adj==1e6
assert d.loc[('SML',n)].split_factor==1 and not (sp.applied_date>n).any()
assert abs(d.loc[('PST','2026-11-30')].c_adj-10)<1e-9 and d.loc[('PST','2026-12-01')].split_factor==1
d,sp,days=run('2027-01-12')
assert abs(d.loc[('FUT','2027-01-11')].c_adj-80)<1e-9 and d.loc[('FUT','2027-01-12')].split_factor==1
old,_,days=run('2026-12-28',SRC.replace(LINE,'s=s'));assert abs(old.loc[('FUT','2026-12-28')].c_adj-80)<1e-6,'control: old code should show the fault'
print('PASS')
