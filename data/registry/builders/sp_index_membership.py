"""S&P 500/400/600 constituents + change logs from Wikipedia (CC BY-SA; NOT official S&P data) -> refdata/sp_index_changes.parquet, sp_index_constituents.parquet.
(Fetched directly: the apis sp-index-membership API truncates constituents at 500 rows and its change log is shorter than Wikipedia's.)
changes: index_code,date(effective),added_symbol,added_name,removed_symbol,removed_name,reason,available_at,fetched_at.
available_at = effective date 00:00 America/New_York (announcement date is NOT in the source; conservative = after announcement).
constituents: index_code,asof_date,symbol,name,sector,sub_industry,headquarters,date_added,cik,founded. Dated snapshots accumulate (asof_date = fetch date).
Reconstruct membership at D: start from latest snapshot, undo changes with date > D (adds removed, removes re-added). Completeness of old changes unverified."""
import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import io,os,requests,pandas as pd
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
H={'User-Agent':'ben@sack.io research (personal)'}
P={'sp500':'List_of_S%26P_500_companies','sp400':'List_of_S%26P_400_companies','sp600':'List_of_S%26P_600_companies'}
today=pd.Timestamp.today().normalize();now=pd.Timestamp.utcnow()
C=[];S=[]
import re
K=re.search(r'=\s*(\S+)',open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1).strip('"\'')
M={'Symbol':'symbol','Security':'name','GICS Sector':'sector','GICS Sub-Industry':'sub_industry','Headquarters Location':'headquarters','Date added':'date_added','CIK':'cik','Founded':'founded'}
for ix,u in P.items():
    t=pd.read_html(io.StringIO(requests.get('https://en.wikipedia.org/wiki/'+u,headers=H,timeout=60).text))
    cons=[x for x in t if 'Symbol' in x.columns][0].copy()
    cons.columns=[str(c).strip() for c in cons.columns];cons=cons.rename(columns=M)
    cons=cons[[v for v in M.values() if v in cons.columns]].astype(str)
    cons.insert(0,'index_code',ix);cons.insert(1,'asof_date',today);S.append(cons)
    chs=[x for x in t if isinstance(x.columns,pd.MultiIndex) and ('Date','Date') in list(x.columns)]
    if chs:
        ch=chs[0].copy();ch.columns=['date','added_symbol','added_name','removed_symbol','removed_name','reason']
    else:   # sp500 page has no change table: apis change log for this index
        j=requests.post('http://192.168.1.168:8091/sp-index-membership/run',json={'dataset':'changes','indexes':[ix],'maxItems':5000},headers={'X-RapidAPI-Proxy-Secret':K,'Content-Type':'application/json'},timeout=300).json()
        assert not j.get('truncated')
        ch=pd.DataFrame(j['items'])[['date','addedSymbol','addedName','removedSymbol','removedName','reason']]
        ch.columns=['date','added_symbol','added_name','removed_symbol','removed_name','reason']
    ch=ch.copy();ch['reason']=ch.reason.astype(str);ch.insert(0,'index_code',ix);C.append(ch)
c=pd.concat(C,ignore_index=True)
c['date']=pd.to_datetime(c.date.astype(str).str.replace(r'\[.*?\]','',regex=True).str.strip(),errors='coerce',format='mixed');c=c[c.date.notna()].copy()
for k in('added_symbol','added_name','removed_symbol','removed_name'):c[k]=c[k].where(c[k].notna(),None)
c['available_at']=c.date.dt.tz_localize('America/New_York',nonexistent='shift_forward').dt.tz_convert('UTC');c['fetched_at']=now
c=c.sort_values(['index_code','date']).reset_index(drop=True);c.to_parquet(D+'sp_index_changes.parquet',index=False)
s=pd.concat(S,ignore_index=True);p=D+'sp_index_constituents.parquet'
if os.path.exists(p):o=pd.read_parquet(p);s=pd.concat([o[~o.asof_date.isin(s.asof_date.unique())],s],ignore_index=True)
s.to_parquet(p,index=False)
print('changes',len(c),c.date.min().date(),c.date.max().date(),c.index_code.value_counts().to_dict(),'| constituents',s[s.asof_date==today].groupby('index_code').size().to_dict())
