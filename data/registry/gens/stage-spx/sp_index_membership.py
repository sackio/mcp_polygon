"""S&P 500/400/600 constituents + change logs from Wikipedia (CC BY-SA; NOT official S&P data) -> refdata/sp_index_changes.parquet, sp_index_constituents.parquet.
(Fetched directly: the apis sp-index-membership API truncates constituents at 500 rows and its change log is shorter than Wikipedia's.)
changes: index_code,date(effective),added_symbol,added_name,removed_symbol,removed_name,reason,available_at,fetched_at.
OFFICIAL (12-23, quantum-data 9fee1193): Wikipedia lags S&P by days (SN for AES, effective 12-02, first appeared 12-07). From OFFICIAL_FROM on, a
change comes from the S&P DJI releases (sp_dji_index_announcements), entered once its effective date is here; a Wikipedia row for the same symbol,
index and side within 45 days only lends its reason text. One release row = one add beside one removal in release order (S&P does not pair them).
available_at = max(effective date 00:00 America/New_York, when this table first held the change) for changes from HELD_FROM on; older rows are reconstructed: effective date.
constituents: index_code,asof_date,symbol,name,sector,sub_industry,headquarters,date_added,cik,founded. Dated snapshots accumulate (asof_date = fetch date).
Today's snapshot has the official changes of the last 45 days applied; a name Wikipedia does not list yet takes its fields from its previous index.
Reconstruct membership at D: start from latest snapshot, undo changes with date > D (adds removed, removes re-added). Completeness of old changes unverified."""
import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import io,os,requests,pandas as pd
D=os.environ.get('SPX_D') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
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
eff=lambda x:pd.to_datetime(x).dt.tz_localize('America/New_York',nonexistent='shift_forward').dt.tz_convert('UTC')
OFFICIAL_FROM=pd.Timestamp('2026-11-14');HELD_FROM=pd.Timestamp('2026-10-01');NEAR=pd.Timedelta(days=45);SIDES=('added','removed')
norm=lambda x:None if x is None or x!=x or str(x).strip() in('','nan','None') else str(x).strip().upper().replace('-','.').replace('/','.')
def official(a):
    """S&P DJI release rows -> one row per (index, side, symbol, effective date); a later release that moves the date replaces the earlier one."""
    a=a[a['index'].isin(['S&P 500','S&P MidCap 400','S&P SmallCap 600'])&a.action.isin(['Addition','Deletion'])&a.ticker.notna()&a.effectiveDate.notna()].copy()
    a['index_code']=a['index'].map({'S&P 500':'sp500','S&P MidCap 400':'sp400','S&P SmallCap 600':'sp600'});a['side']=a.action.map({'Addition':'added','Deletion':'removed'})
    a['symbol']=a.ticker.map(norm);a['date']=pd.to_datetime(a.effectiveDate);a=a.sort_values('announcedAt',kind='stable')
    later=[((a.index_code==r.index_code)&(a.side==r.side)&(a.symbol==r.symbol)&(a.announcedAt>r.announcedAt)&(a.announcedAt<=r.announcedAt+NEAR)).any() for r in a.itertuples()]
    return a[~pd.Series(later,index=a.index,dtype=bool)&(a.date>=OFFICIAL_FROM)&(a.date<=today)]
of=official(pd.read_parquet(D+'sp_dji_index_announcements.parquet'))
prev=pd.read_parquet(D+'sp_index_changes.parquet') if os.path.exists(D+'sp_index_changes.parquet') else None
def held(ix,side,sym,date):
    """available_at at which this table already held the change, else None."""
    if prev is None or not sym:return None
    q=prev[(prev.index_code==ix)&(prev[side+'_symbol'].map(norm)==sym)&((prev.date-date).abs()<=NEAR)]
    return q.available_at.min() if len(q) else None
rows=[];used=set()
for (ix,dt,url),g in of.groupby(['index_code','date','url'],sort=True):
    ad,rm=g[g.side=='added'],g[g.side=='removed']
    for i in range(max(len(ad),len(rm))):
        r=dict(index_code=ix,date=dt,reason='S&P DJI release '+str(g.announcedAtEt.iloc[0])[:10])
        for side,x in(('added',ad),('removed',rm)):
            h=x.iloc[i] if i<len(x) else None;r[side+'_symbol']=None if h is None else h.symbol;r[side+'_name']=None if h is None else h.company
            if h is None:continue
            w=c[(c.index_code==ix)&(c[side+'_symbol'].map(norm)==h.symbol)&((c.date-dt).abs()<=NEAR)]
            used|={(k,side) for k in w.index}
            for t in w.reason:r['reason']=t if t not in('nan','None') and r['reason'].startswith('S&P DJI release') else r['reason']
        rows.append(r)
for k,side in used:c.loc[k,[side+'_symbol',side+'_name']]=None
c=c[c.added_symbol.notna()|c.removed_symbol.notna()]
c=pd.concat([c,pd.DataFrame(rows)],ignore_index=True) if rows else c
seen=[[held(r.index_code,x,norm(getattr(r,x+'_symbol')),r.date) if norm(getattr(r,x+'_symbol')) else pd.NaT for x in SIDES] for r in c.itertuples()]
first=pd.to_datetime(pd.Series([max([now if t is None else t for t in v if t is None or pd.notna(t)]) for v in seen],index=c.index),utc=True)
c['available_at']=eff(c.date).where(c.date<HELD_FROM,pd.concat([eff(c.date),first],axis=1).max(axis=1)).astype('datetime64[ns, UTC]')
c['fetched_at']=now
c=c.sort_values(['index_code','date'],kind='stable').reset_index(drop=True);c.to_parquet(D+'sp_index_changes.parquet',index=False)
s=pd.concat(S,ignore_index=True);late=[]
for r in of[of.date>=today-NEAR].sort_values(['date','side'],kind='stable').itertuples():   # added before removed: the add reads the old index's row
    m=(s.index_code==r.index_code)&(s.symbol.map(norm)==r.symbol)
    if ((of.index_code==r.index_code)&(of.symbol==r.symbol)&(of.date>r.date)).any():continue   # a later change of the same name decides
    if r.side=='removed' and m.any():s=s[~m];late.append('-%s %s'%(r.symbol,r.index_code))
    if r.side=='added' and not m.any():
        o=s[s.symbol.map(norm)==r.symbol];n=o.iloc[0].to_dict() if len(o) else dict(symbol=r.symbol,name=r.company,sector=r.sector)
        n.update(index_code=r.index_code,asof_date=today,date_added=str(r.date.date()));s=pd.concat([s,pd.DataFrame([n])],ignore_index=True);late.append('+%s %s'%(r.symbol,r.index_code))
s['asof_date']=pd.to_datetime(s.asof_date).astype('datetime64[us]')
print('official changes',len(of),'not on Wikipedia yet, applied to today:',late)
p=D+'sp_index_constituents.parquet'
if os.path.exists(p):o=pd.read_parquet(p);s=pd.concat([o[~o.asof_date.isin(s.asof_date.unique())],s],ignore_index=True)
s['asof_date']=s.asof_date.astype('datetime64[us]');s.to_parquet(p,index=False)
print('changes',len(c),c.date.min().date(),c.date.max().date(),c.index_code.value_counts().to_dict(),'| constituents',s[s.asof_date==today].groupby('index_code').size().to_dict())
