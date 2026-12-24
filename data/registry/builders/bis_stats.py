"""BIS statistics via apis bis-statistics -> refdata/bis_vintages.parquet (append-only via _apis_util.merge: captured_at, hash h, backfill).
Presets: policy-rates (monthly), policy-rates-daily (from 2018), effective-exchange-rates, usd-exchange-rates, credit-gap, property-prices. 'cpi' preset returns nothing (gateway error) -> skipped.
One call per (preset,country,window); windows split recursively on the 500-row cap. available_at INFERRED (UTC): daily +1d 12:00Z, monthly period end +30d, quarterly period end +120d.
Usage: bis_stats.py backfill | daily"""
import sys,os,ast,datetime as dt,pandas as pd,_apis_util as u
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/bis_vintages.parquet'
CC='AE AR AT AU BE BR CA CH CL CN CO CZ DE DK ES FI FR GB GR HK HU ID IE IL IN IS IT JP KR LU MX MY NL NO NZ PE PH PL PT RO RU SA SE SG TH TR XM ZA US'.split()
PR={'policy-rates':1946,'policy-rates-daily':2018,'effective-exchange-rates':1964,'usd-exchange-rates':1950,'credit-gap':1960,'property-prices':1965}
ROW=[0]   # failed calls in a row
def pull(p,c,a,b,out,bad):
    if ROW[0]>=6:bad.append((p,c,a,b));return   # source is down (12-23: 502 after 32 s on every call; 288 calls would outlast the regen's 5 h limit)
    r=u.call('bis-statistics',{'presets':[p],'countries':[c],'startPeriod':str(a),'endPeriod':str(b),'maxItems':500},tries=2)
    ROW[0]=ROW[0]+1 if r is None else 0
    if r is None:bad.append((p,c,a,b));return
    if r.get('truncated') and b>a:
        m=(a+b)//2;pull(p,c,a,m,out,bad);pull(p,c,m+1,b,out,bad);return
    out+=r['items']
def unseen(o,path):
    """Rows whose value differs from the newest stored one for the same series and period. merge() hashes the label text too, and apis now
    serves BIS's bulk files when the API is down (apis@a7a711cb), whose labels can differ: without this a relabel reads as a revision."""
    if not os.path.exists(path):return o
    def key(d):return d.preset+'|'+d.country_code+'|'+d.codes.map({c:str(sorted(ast.literal_eval(c).items())) for c in d.codes.unique()})+'|'+d.unit.astype(str).str.contains('year-on-year',case=False).map(str)+'|'+d.period   # property prices: index and yoy share codes
    old=pd.read_parquet(path,columns=['preset','country_code','codes','unit','period','value','captured_at'])
    last=old.assign(k=key(old)).sort_values('captured_at',kind='stable').drop_duplicates('k',keep='last').set_index('k').value
    was=key(o).map(last).astype(float);v=o.value.astype(float)
    return o[~((was-v).abs()<=1e-9*v.abs().clip(lower=1))]
def main(back):
    y=dt.date.today().year;out=[];bad=[]
    for p,y0 in PR.items():
        for c in CC:
            pull(p,c,y0 if back else y-1,y,out,bad)
        print(p,len(out),len(bad),flush=True)
    if ROW[0]>=6:print('SOURCE DOWN: stopped after 6 failed calls in a row;',len(bad),'of',len(PR)*len(CC),'pulls missing',flush=True)
    if not out:sys.exit('bis_stats: no rows; file untouched')
    d=pd.DataFrame(out);d['codes']=d.codes.astype(str);d['dimensions']=d.dimensions.astype(str)
    def pe(s):
        if 'Q' in s:return pd.Period(s.replace('-',''),'Q').end_time.normalize()
        if len(s)==7:return pd.Period(s,'M').end_time.normalize()
        return pd.Timestamp(s)
    d['pend']=d.period.map(pe);dly=d.period.str.len()==10;q=d.period.str.contains('Q')
    d['available_at']=[pd.Timestamp(e+pd.Timedelta(days=1 if a else (120 if k else 30)),tz='UTC')+pd.Timedelta(hours=12 if a else 0) for e,a,k in zip(d.pend,dly,q)]
    cols=['preset','dataflow','countryCode','country','series','period','value','unit','unitMultiplier','codes','dimensions','available_at']
    o=d[[c for c in cols if c in d]].rename(columns={'countryCode':'country_code','unitMultiplier':'unit_multiplier'}).drop_duplicates(['preset','country_code','series','period','value'])
    n=unseen(o,R)
    if n.empty:open(R+'.checked','a').close();os.utime(R+'.checked')
    print('rows',len(o),'new or changed',len(n),'bad',len(bad),bad[:5],'merged',u.merge(R,n,back))
if __name__=='__main__':main(len(sys.argv)>1 and sys.argv[1]=='backfill')
