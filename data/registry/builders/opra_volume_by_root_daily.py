# Daily OPRA contract volume per option ROOT from raw us_options_opra/day_aggs_v1 (server5 /mnt/store), 2014-06+. Incremental, idempotent.
# thread-tradedesk-20 (os5 signal, extends occ_options_volume back before 2024-10). Same parse as opra_putcall_daily.py.
# -> data/refdata/opra_volume_by_root_daily.parquet: date, root, root_base (trailing digits stripped: adjusted roots like AAPL1 -> AAPL),
#    put_volume, call_volume, n_contracts, available_at (next day 09:00 ET, INFERRED: the day file lands overnight).
import pandas as pd,glob,os,re
R='/mnt/store/zpolygon/us_options_opra/day_aggs_v1/';O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/opra_volume_by_root_daily.parquet'
old=pd.read_parquet(O) if os.path.exists(O) else None
done=set(old.date) if old is not None else set()
pat=re.compile(r'^O:([A-Z]+\d*)\d{6}([CP])\d{8}$');out=[];nd=0
def save(out,old):  # flush every 60 days: a full 2014+ run takes >1 h and must be resumable
    n=pd.concat(out,ignore_index=True);n['root_base']=n.root.str.replace(r'\d+$','',regex=True)
    n['available_at']=(pd.to_datetime(n.date)+pd.Timedelta(days=1,hours=9)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
    n=n[['date','root','root_base','put_volume','call_volume','n_contracts','available_at']]
    o=pd.concat([old,n],ignore_index=True) if old is not None else n
    o=o.sort_values(['date','root']).reset_index(drop=True);o.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O);return o
for f in sorted(glob.glob(R+'*/*/*.parquet')):
    d=os.path.basename(f)[:10]
    if d<'2014-06-01' or d in done: continue
    x=pd.read_parquet(f,columns=['ticker','volume']);p=x.ticker.str.extract(pat);x['root']=p[0];x['cp']=p[1];x=x.dropna(subset=['root'])
    g=x.pivot_table(index='root',columns='cp',values='volume',aggfunc='sum',fill_value=0).reindex(columns=['P','C'],fill_value=0)
    g=g.rename(columns={'P':'put_volume','C':'call_volume'}).join(x.groupby('root').size().rename('n_contracts')).reset_index()
    g['date']=d;out.append(g);nd+=1
    if len(out)>=60:old=save(out,old);out=[];print('through',d,flush=True)
if out:old=save(out,old)
o=pd.read_parquet(O,columns=['date']) if os.path.exists(O) else None
print('added days',nd,'rows',None if o is None else len(o),'min',None if o is None else o.date.min(),'max',None if o is None else o.date.max())
