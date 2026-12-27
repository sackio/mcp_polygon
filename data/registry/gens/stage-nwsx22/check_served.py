import sys,os
reg,root=sys.argv[1:3]
os.environ.update(QF_REGISTRY_V0=reg,QF_ASOF_STORE=root,QF_DUCKDB_MEM='2000MB',QF_DUCKDB_THREADS='2',TZ='UTC')
sys.path.insert(0,os.environ['QF_PIPELINE'])
from qfdata.asof import store_door as D
c=D._con();n='nws_alerts_live_v1';s=D._src(n)
print(root[:16],c.execute(f"""select count(*),count(*) filter(e<cap),round(median((e-cap)/6e10),2) med_min_after_receipt,round(quantile_cont((e-cap)/6e10,.99),1),round(max((e-cap)/6e10),1) max_min
 from (select visible_at e,epoch_ns(received_at) cap from {s} where alert_id<>'__planted__')""").fetchone())
