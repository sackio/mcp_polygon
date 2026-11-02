# Daily total-OPRA put/call volume from raw us_options_opra/day_aggs_v1 (server5 /mnt/store). Incremental, idempotent.
# Output NAS-readable: data/refdata/opra_putcall_daily.parquet (date,put_volume,call_volume,total_pcr,n_rows,unparsed,written_at)
import pandas as pd,glob,os,re,datetime as D
R='/mnt/store/zpolygon/us_options_opra/day_aggs_v1/';O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/opra_putcall_daily.parquet'
old=pd.read_parquet(O) if os.path.exists(O) else None
done=set(old.date) if old is not None else set()
rows=[];now=D.datetime.now(D.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
pat=re.compile(r'^O:[A-Z]+\d*\d{6}([CP])\d{8}$')
for f in sorted(glob.glob(R+'*/*/*.parquet')):
    d=os.path.basename(f)[:10]
    if d<'2014-06-01' or d in done: continue
    x=pd.read_parquet(f,columns=['ticker','volume']);cp=x.ticker.str.extract(pat,expand=False)
    ok=cp.notna();g=x.volume[ok].groupby(cp[ok]).sum()
    p=float(g.get('P',0));c=float(g.get('C',0))
    rows.append({'date':d,'put_volume':p,'call_volume':c,'total_pcr':p/c if c else None,'n_rows':int(ok.sum()),'unparsed':int((~ok).sum()),'written_at':now})
if rows:
    n=pd.DataFrame(rows);o=pd.concat([old,n]) if old is not None else n
    o=o.sort_values('date');o.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O)
print('added',len(rows),'max',(pd.read_parquet(O).date.max() if os.path.exists(O) else None))
