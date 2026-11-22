"""option_anomaly tail: extends refdata/option_anomaly/{flagged_2026,contract_day_rollup_2026,flag_counts_daily,null_rate_daily}.parquet to the newest OPRA trades_v1 day.
Rules identical to the 2026-10-08 build (reproduced exactly 2026-10-15: baselines 977/977 roots ratio 1.000; flag/class/ratios 100% on 2026-10-06). See option_anomaly/README.txt.
Per-day root p99 (non-multileg, non-cancel) cached in /tmp/oa_tail (rebuilt as needed); baseline = mean of prior 20 sessions. Skips if already current. Year-boundary days are written to that year's file only if it exists (2026 only here)."""
import os,sys,duckdb,pandas as pd,pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
D=os.environ.get('OA_DIR','/mnt/nas/data/code/forks/mcp_polygon/data/refdata/option_anomaly/')
PC='/mnt/nas/data/code/forks/mcp_polygon/.cache/oa_tail/'   # per-day p99 cache, survives pods
R='/mnt/store/zpolygon/us_options_opra/trades_v1/';O=R;S='/mnt/store/zpolygon/us_stocks_sip/minute_aggs_v1/'
os.makedirs('/tmp/oa_tail',exist_ok=True);os.makedirs(PC,exist_ok=True)
def days_of(y):return sorted(f[:-8] for m in sorted(os.listdir(R+str(y))) for f in os.listdir(R+f'{y}/{m}') if f.endswith('.parquet'))
ALLDAYS=days_of(2026)
HAVE=pc.max(pq.ParquetFile(D+'flagged_2026.parquet').read(columns=['date'],use_threads=False)['date']).as_py()
todo=[x for x in ALLDAYS if x>HAVE and os.path.exists(S+f'{x[:4]}/{x[5:7]}/{x}.parquet')]
if not todo:print('option_anomaly: current',HAVE);sys.exit(0)
def p99(day,out,variant='nonml'):
    y,m=day[:4],day[5:7]
    c=duckdb.connect();c.execute("set threads=2; set memory_limit='1100MB'; set temp_directory='/tmp/oa_tail/spill'; set preserve_insertion_order=false")
    where="correction=0 and (conditions is null or try_cast(conditions as int) not between 201 and 208) and (conditions is null or try_cast(conditions as int) not in (247,248))"
    if variant=='nonml': where+=" and (conditions is null or try_cast(conditions as int) not between 232 and 246)"
    c.execute(f"""copy (select regexp_extract(ticker,'^O:(.*?)[0-9]{{6}}[CP][0-9]{{8}}$',1) root,
      quantile_cont(size,0.99) p99s, quantile_cont(price*size*100,0.99) p99p, count(*) n
      from '{R}{y}/{m}/{day}.parquet' where {where} group by 1) to '{out}' (format parquet)""")

def build(day,out):
    dates=[x for x in ALLDAYS if x<day][-20:]
    P=pd.concat([pd.read_parquet(PC+f'p_{d}.parquet').assign(date=d) for d in dates])
    n=P.groupby('root').date.nunique();b=P.groupby('root')[['p99s','p99p']].mean().join(n.rename('ns'));b=b[b.ns>=5].reset_index().rename(columns={'p99s':'base_sz99','p99p':'base_pr99'})
    y,m=day[:4],day[5:7]
    c=duckdb.connect();c.execute("set threads=2; set memory_limit='1100MB'; set temp_directory='/tmp/oa_tail/spill'; set preserve_insertion_order=false");c.register('b',b)
    c.execute(f"""create table t as select ticker,sip_timestamp,price,size,price*size*100 prem,coalesce(try_cast(conditions as int),-1) cond,exchange,
     regexp_extract(ticker,'^O:(.*?)([0-9]{{6}})([CP])([0-9]{{8}})$',1) root, regexp_extract(ticker,'^O:(.*?)([0-9]{{6}})([CP])([0-9]{{8}})$',2) ex, regexp_extract(ticker,'^O:(.*?)([0-9]{{6}})([CP])([0-9]{{8}})$',3) cp, regexp_extract(ticker,'^O:(.*?)([0-9]{{6}})([CP])([0-9]{{8}})$',4)::double/1000 strike
     from '{O}{y}/{m}/{day}.parquet' where correction=0 and (conditions is null or try_cast(conditions as int) not between 201 and 208) and (conditions is null or try_cast(conditions as int) not in (247,248))
     and (price*size*100>=50000 or size>=200)""")
    c.execute(f"create table s as select ticker root,window_start+60000000000 avail,close from '{S}{y}/{m}/{day}.parquet'")
    r=c.execute("""select t.*,b.base_sz99,b.base_pr99,s.close root_px_prev_close from t left join b using(root)
     asof left join s on t.root=s.root and t.sip_timestamp>=s.avail and t.sip_timestamp-s.avail<=300000000000 + 0""").df() if False else None
    t=c.execute("select * from t").df();sd=c.execute("select * from s order by root,avail").df()
    t=t.sort_values('sip_timestamp');sd=sd.sort_values('avail')
    t=pd.merge_asof(t,sd,left_on='sip_timestamp',right_on='avail',left_by='root',right_by='root',direction='backward',tolerance=300_000_000_000).rename(columns={'close':'root_px_prev_close'}).drop(columns='avail')
    t=t.merge(b[['root','base_sz99','base_pr99']],on='root',how='left')
    t['expiry']=pd.to_datetime(t.ex,format='%y%m%d')
    def cl(x):
        if x==-1:return 'nocode'
        if x in(219,228,230):return 'sweep'
        if 232<=x<=246:return 'multileg'
        if x==231:return 'floor'
        if x in(209,210,227,229):return 'outright'
        return 'unknown'
    t['class']=t.cond.map(cl)
    t['ratio_size']=t['size']/t.base_sz99;t['ratio_prem']=t.prem/t.base_pr99
    sv=(t['size']>=50)&(t.ratio_size>=3);pv=(t.prem>=50000)&(t.ratio_prem>=3)
    t['flag']=['both' if a and b_ else 'size_vs_norm' if a else 'premium_vs_norm' if b_ else '' for a,b_ in zip(sv,pv)]
    t['abs_flag']=(t.prem>=1e6)|(t['size']>=1000)
    t['date']=day
    ro=t.groupby(['ticker','root','cp','strike','expiry']).agg(n_prints=('size','size'),size_sum=('size','sum'),prem_sum=('prem','sum'),first_ts=('sip_timestamp','min'),last_ts=('sip_timestamp','max'),max_print_prem=('prem','max'),classes=('class',lambda x:','.join(sorted(set(x))))).reset_index()
    fi=t.sort_values('sip_timestamp').groupby(['ticker']).root_px_prev_close.first().rename('root_px_first');ro=ro.join(fi,on='ticker');ro['vwap']=ro.prem_sum/(ro.size_sum*100);ro['date']=day;ro=ro[ro.prem_sum>=100000]
    ro.to_parquet(out.replace('new_','ro_'),index=False)
    t=t[(t.flag!='')|t.abs_flag].copy()
    t=t.rename(columns={'cp':'cp'})[['ticker','root','sip_timestamp','price','size','prem','cond','exchange','base_sz99','base_pr99','root_px_prev_close','expiry','cp','strike','class','ratio_size','ratio_prem','flag','abs_flag','date']]
    t['cond']=t.cond.astype('int32')
    t.to_parquet(out,index=False);print(day,len(t))
    

need=[x for x in ALLDAYS if x>=ALLDAYS[max(0,ALLDAYS.index(todo[0])-20)] and x<=todo[-1]]
for x in need:
    f=PC+f'p_{x}.parquet'
    if not os.path.exists(f):p99(x,f+'.part');os.replace(f+'.part',f)
F=[];Ro=[];NR=[]
for x in todo:
    build(x,f'/tmp/oa_tail/new_{x}.parquet');F.append(pd.read_parquet(f'/tmp/oa_tail/new_{x}.parquet'));Ro.append(pd.read_parquet(f'/tmp/oa_tail/ro_{x}.parquet'))
    n,k=duckdb.connect(config={'memory_limit':'1100MB','threads':'2'}).sql(f"select count(*),sum((conditions is null)::int) from '{R}{x[:4]}/{x[5:7]}/{x}.parquet'").fetchone();NR.append((x,n,k,k/n))
def app(name,new):
    # stream: old row groups (minus todo days) then the new rows, so peak RSS does not grow with the year file
    f=pq.ParquetFile(D+name);sch=f.schema_arrow
    with pq.ParquetWriter(D+name+'.part',sch) as w:
        for g in range(f.num_row_groups):
            for b in f.iter_batches(batch_size=1<<17,row_groups=[g],use_threads=False):
                t=pa.Table.from_batches([b],sch);t=t.filter(pc.invert(pc.is_in(t['date'],value_set=pa.array(todo,sch.field('date').type))))
                if t.num_rows:w.write_table(t)
        w.write_table(pa.Table.from_pandas(new[sch.names],schema=sch,preserve_index=False))
    os.replace(D+name+'.part',D+name)
fl=pd.concat(F);app('flagged_2026.parquet',fl);app('contract_day_rollup_2026.parquet',pd.concat(Ro))
app('flag_counts_daily.parquet',fl[fl.flag!=''].groupby(['date','class','flag']).size().rename('n').reset_index())
app('null_rate_daily.parquet',pd.DataFrame(NR,columns=['date','n_trades','n_null_conditions','null_rate']))
print('option_anomaly: added',todo)
