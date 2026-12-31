#!/usr/bin/env python3
"""cron_gen: massive's host crons -> k8s (Ben #system 11-09 00:22 "massive ... need to all be on kubernetes"; cluster terms 11-09 00:24).
  cron_gen.py import   read server5 `crontab -l`, keep massive lines (forks/mcp_polygon, not tradedesk options), write jobs.tsv (the committed spec)
  cron_gen.py yaml     jobs.tsv -> massive-cron.yaml (CronJobs, ns massive) + massive-loop.yaml (one Deployment for jobs every <=5 min)
jobs.tsv columns: name, schedule, kind (cron|loop|hold), prio (pipe|batch), mem (Gi), cmd. kind=hold = not migrated yet (heavy/control/store; see note).
Every pod: image massive-builders (pandas 2.3.3 pinned), uid 1000, workers only, NAS /mnt/nas/data hostPath (type Directory, same path),
/mnt/overflow + server5 zpolygon by NFS, memory request == limit, concurrencyPolicy Forbid (replaces the host flock), TZ America/New_York."""
import sys,os,re,subprocess,shlex
H=os.path.dirname(os.path.abspath(__file__));SPEC=H+'/jobs.tsv';IMG='192.168.1.207:5050/massive-builders:2026-11-18'
FORKS_RO={'/mnt/nas/data/code/forks/getfactormodels/src'}   # factor_returns imports getfactormodels (pinned fork b9675ab)
IMGX={'factor_returns':'192.168.1.207:5050/massive-builders:2026-12-19-gfm'}   # 2026-11-18 + getfactormodels deps (httpx, diskcache, platformdirs, python-calamine; --no-deps, pyarrow stays 22): one job, not all 92
HOLD={'offhours_gate','suspend_window','sync_s7nvme','watchdog-catalog','watchdog-usage','watchdog','earnings-release-first-time'}   # 11-29 Ben #system (system/a9q): 7 batch builders moved to k8s, cluster sizing msg 5cfadb23   # 11-21: earnings-release-first-time needs host docker exec mind-pgvector; topup + eia_bulk OOM at 4Gi in k8s (not light)
BACKOFF={'edgar_filing_lane':1,'mind-earnings-factors-vintages':1,'registry-regen':3,'regen_heavy':2,'wiki_ticker_pageviews':2}  # 11-16: preempted by live engine shards; 11-18 regen_heavy OOM-killed in cftc_cot after finra_short_interest (each fits 4.5Gi alone); 11-23+11-24 wiki preempted by tradedesk ~04:40Z; stages resume from .cache/regen/<date>.<stage> markers
DEADLINE={'levinv_map':1800,'sec_filing_events-today':1500,'sec_13f_institutional':1500,'macro-surprise-watch':8400,'treasury-curve-evening':2100,'futures_daily':6600,'edgar_filing_lane':1800,'mind-earnings-factors-vintages':360,'build_stock_day_aggs_adj':21600,'benzinga_headlines-topup':21600,'sec_company_facts':7500,'usaspending_contract_txns':14400,'sec_customer_concentration':7500,'day_aggs_adj':1800,'day_aggs_final':2700,'option_anomaly_tail':12600,'options_oi_underlying_daily':1800,'apis_snapshot_pit':3600,'fx-minute-v2':3600,'ibkr_shortable':600,'wiki_ticker_pageviews':3900,'ff5_mom_daily':600,'regen_heavy':19800,'sec_insider_edgar_tail':2400,'options-oi-snapshot':1800,'registry-regen':18000,'refresh_cboe-evening':600}   # s; finish before the 09:15 NAS closed window (cluster 11-09)
NODESEL={'levinv_map':{'workload-tier':'batch-cpu'},'sec_filing_events-today':{'workload-tier':'batch-cpu'},'sec_13dg_stakes':{'kubernetes.io/hostname':'server3'},'sec_13f_institutional':{'kubernetes.io/hostname':'server3'},'build_stock_day_aggs_adj':{'workload-tier':'batch-cpu'},'resort_day_aggs_unadj':{'kubernetes.io/hostname':'server3'},'sec_company_facts':{'workload-tier':'batch-cpu'},'sec_customer_concentration':{'workload-tier':'batch-cpu'},'usaspending_contract_txns':{'workload-tier':'batch-cpu'},'benzinga_headlines-topup':{'workload-tier':'batch-cpu'},'eia_bulk':{'workload-tier':'batch-cpu'},'day_aggs_adj':{'kubernetes.io/hostname':'server3'},'day_aggs_final':{'kubernetes.io/hostname':'server3'},'option_anomaly_tail':{'workload-tier':'batch-cpu'},'options_oi_underlying_daily':{'workload-tier':'batch-cpu'},'nws_vtec_events':{'kubernetes.io/hostname':'server3'},'apis_snapshot_pit':{'kubernetes.io/hostname':'server5'},'fx-minute-v2':{'kubernetes.io/hostname':'server5'},'ibkr_shortable':{'workload-tier':'batch-cpu'},'wiki_ticker_pageviews':{'workload-tier':'batch-cpu'},'ff5_mom_daily':{'workload-tier':'batch-cpu'},'registry-regen':{'workload-tier':'batch-cpu'}}
S5TOL=[{'key': 'cluster.barn/s5-live-only', 'operator': 'Equal', 'value': 'true', 'effect': 'NoSchedule'}, {'key': 'node-role', 'operator': 'Exists', 'effect': 'NoSchedule'}]   # cluster 11-21 option (a): no worker block fits 10-11Gi; s5 only off-hours (07:20 ET, fx moved 09:40->16:45 ET; runs ~5 min; deadline 1h keeps both out of 08:30-16:30), scratch on overflow
S5TMP={'apis_snapshot_pit':'/mnt/overflow/massive/s5cron/apis-snapshot-pit','fx-minute-v2':'/mnt/overflow/massive/s5cron/fx-minute-v2'}
TOLER={'sec_13dg_stakes':[{'key':'cluster.barn/batch-avoid','operator':'Exists'},{'key':'cluster.barn/swap-full','operator':'Equal','value':'true','effect':'NoSchedule'}],'sec_13f_institutional':[{'key':'cluster.barn/batch-avoid','operator':'Exists'},{'key':'cluster.barn/swap-full','operator':'Equal','value':'true','effect':'NoSchedule'}],'build_stock_day_aggs_adj':[{'key':'qlib-build','operator':'Equal','value':'reserved','effect':'NoSchedule'}],'benzinga_headlines-topup':[{'key':'qlib-build','operator':'Equal','value':'reserved','effect':'NoSchedule'}],'apis_snapshot_pit':S5TOL,'fx-minute-v2':S5TOL}   # cluster 11-17 18:20; swap-full on the two sec_13 jobs only: cluster 83605520, 12-31
STARTDL={'option_anomaly_tail':10800,'sec_insider_edgar_tail':1800}   # cluster 11-17: late start must not overlap desk 14's 07:10 read   # cluster 11-15 02:48: batch-cpu pin (runs past 09:30; qf-shard closed to batch in trading hours)
CPU={'sec_filing_events-today':'1','sec_13dg_stakes':'1','sec_13f_institutional':'1','regen_heavy':'1','build_stock_day_aggs_adj':'2','sec_company_facts':'1','usaspending_contract_txns':'1','sec_customer_concentration':'1','benzinga_headlines-topup':'1','eia_bulk':'1','resort_day_aggs_unadj':'1','day_aggs_adj':'2','day_aggs_final':'2','option_anomaly_tail':'1','options_oi_underlying_daily':'250m'}   # cluster 11-21: req==lim
EXTRAHOST={n:['server3'] for n in ('sla_watchdog','capture_freshness','congress_firstseen','sec_insider_edgar_tail','edgar_filing_lane')}   # cluster+navigator 11-27 06:27 ET (msg 7610df58); edgar_filing_lane navigator 12-14 20:38Z (8Gi, unschedulable on workers 12-12..12-14): worker squeeze, monitors and 15-min PIT tails may also land on server3
TMPSIZE={'build_stock_day_aggs_adj':'12Gi','sec_company_facts':'8Gi','usaspending_contract_txns':'4Gi','day_aggs_adj':'4Gi','day_aggs_final':'40Gi'}   # cluster+navigator 11-25 server3 terms: hostname pin, daily-pipeline-nopreempt, 6Gi req=lim, emptyDir <=40Gi (DuckDB spill)
SPILL_S3={'day_aggs_adj','day_aggs_final'}   # cluster 12-24 03:53 ET (decb1f06): server3 preferred, untainted batch-cpu workers allowed, /tmp peak reserved
MEMTMP={'sec_filing_events-today':'1Gi','sec_13dg_stakes':'1Gi','sec_13f_institutional':'2Gi'}   # cluster 12-26 12:38 ET (d241bb39): server3 for good, priority p20-s3, nothing on its local disk: /tmp in RAM, inside the memory limit; sec_filing_events-today and sec_13dg_stakes the same, cluster 12-28 (256af3cc)
EPHEM={'day_aggs_adj','day_aggs_final','build_stock_day_aggs_adj','eia_bulk','sec_customer_concentration','usaspending_contract_txns'}   # builders that spill to /tmp (DuckDB)
HIST={'mind-earnings-factors-vintages':(1,3),'options_oi_underlying_daily':(2,3),'refresh_cboe-evening':(7,3)}   # cluster 11-21
MEM={'earnings-release-first-time':3,'item101-daily':3,'opra-putcall':2,'fx-minute-v2':3,'market-cap':2,'forex-flatfile-sync':2}
def strip(c):
    c=re.sub(r'^\s*flock -n (-E \d+ )?\S+ ','',c)                                   # Forbid replaces flock
    m=re.fullmatch(r"sh -c '(.*)'",c.strip())
    c=m.group(1) if m else c
    c=re.sub(r'(cd \S+ && )flock -n (-E \d+ )?\S+ ',r'\1',c)
    return c.replace('\\%','%').strip()
def name_of(c):
    m=re.search(r'run_quiet\.py ([a-z0-9-]+)',c)
    if m:return m.group(1)
    m=re.search(r'([A-Za-z0-9_]+)\.(py|sh)((?: --?[a-z]+)?)',c);n=m.group(1)+(m.group(3).replace(' ','').replace('--','-') if m.group(3) else '')
    return n
def kind_of(sch,n):
    if n.split('-')[0] in HOLD or n in HOLD:return 'hold'
    mi=sch.split()[0]
    return 'loop' if mi=='*' or re.fullmatch(r'\*/[1-5]',mi) else 'cron'
if sys.argv[1]=='import':
    L=subprocess.run(['crontab','-l'],capture_output=True,text=True).stdout.splitlines();rows=[];seen={}
    for l in L:
        if l.lstrip().startswith('#') or 'forks/mcp_polygon' not in l or re.search(r'projects/options|anomaly_signal|/opra_day|trades_v1:/tape',l):continue
        f=l.split(None,5);sch=' '.join(f[:5]);cmd=re.sub(r'\s+#[^\']*$','',f[5]).strip();c=strip(cmd);n=name_of(c)
        seen[n]=seen.get(n,0)+1;nm=n if seen[n]==1 else f'{n}-{seen[n]}'
        k=kind_of(sch,n);rows.append((nm,sch,k,'batch' if k=='hold' else 'pipe',str(MEM.get(n,1)),c))
    with open(SPEC,'w') as o:
        o.write('name\tschedule\tkind\tprio\tmem_gi\tcmd\n')
        for r in rows:o.write('\t'.join(r)+'\n')
    from collections import Counter;print(len(rows),Counter(r[2] for r in rows))
    sys.exit()
import yaml
J=[dict(zip(['name','schedule','kind','prio','mem','cmd'],l.rstrip('\n').split('\t'))) for l in open(SPEC).readlines()[1:]]
W=[f'worker{i}' for i in range(1,41)];BIGW=['worker14','worker17','worker18']   # >15.3Gi barn cap: 30Gi+ workers only (cluster 11-09 01:53)
def kname(n):return 'massive-'+re.sub(r'[^a-z0-9]+','-',n.lower()).strip('-')[:40]
REPO='/mnt/nas/data/code/forks/mcp_polygon'
def extra_mounts(cmd):
    # NAS whole-mount is denied (policy nas-whole-mount-deny): mount the repo rw + read-only only what the job's scripts reference outside it
    B=REPO+'/data/registry/';fs=set()
    def dep(f):
        if f in fs or not os.path.exists(f):return
        fs.add(f)
        import ast
        for n in ast.walk(ast.parse(open(f).read())):
            for nm in ([x.name for x in n.names] if isinstance(n,ast.Import) else [n.module] if isinstance(n,ast.ImportFrom) and n.module else []):
                dep(os.path.join(os.path.dirname(f),nm.split('.')[0]+'.py'))
            # a builder run as a subprocess is named by a string, not an import (12-25: congress_firstseen ran congress_trades.py without the apis key; every pull failed unseen)
            if isinstance(n,ast.Call) and getattr(n.func,'attr','') in ('run','call','check_call','Popen') and '/builders/' in f:
                for k in ast.walk(n):
                    if isinstance(k,ast.Constant) and isinstance(k.value,str) and re.fullmatch(r'[A-Za-z0-9_/]+\.py',k.value):dep(B+'builders/'+os.path.basename(k.value))
    for m in re.finditer(r'([A-Za-z0-9_/\.]+\.py)',cmd):
        for d in (B+'builders/',B):dep(d+os.path.basename(m.group(1)))
    for m in re.finditer(r'for \w+ in ([\w ]+); *do',cmd):   # builders run as $b.py in a shell loop (regen_heavy; 12-25)
        for b in m.group(1).split():dep(B+'builders/'+b+'.py')
    out=set()
    for f in fs:
        for m in re.finditer(r'/mnt/nas/data/[A-Za-z0-9_\-\./]+',open(f).read()):
            x=m.group(0).rstrip('/.')
            if x.startswith(REPO):continue
            if x.startswith('/mnt/nas/data/code/forks'):
                if x in FORKS_RO:out.add(x)   # sibling fork checkouts a builder imports, mounted ro at that dir only
                continue
            out.add(x if os.path.isfile(x) else '/'.join(x.split('/')[:6]))
    if 'vintage_capture.py' in cmd:
        # vintage_capture reads its sources from catalog.json, not literals: mount each listed source's DIRECTORY ro (a dir, not the file,
        # so an atomic rename by the owner is seen). consensus_from_news_v1 (mind/data/exports) was unmounted from 11-21: ERR no file, 12-17.
        import csv,json
        cat={x['name']:x for x in json.load(open(B+'catalog.json'))['datasets']}
        for r in csv.DictReader(open(B+'vintage_capture.tsv'),delimiter='\t'):
            q=(cat.get(r.get('name') or '') or {}).get('path')
            if q and q.startswith('/mnt/nas/data/') and not q.startswith('/mnt/nas/data/code/forks'):out.add(os.path.dirname(q))
    return sorted(o for o in out if os.path.exists(o))
def scan_text(cmd):
    # a driver that launches builders as SUBPROCESSES (refresh_misc etc.) names them in its source, not via imports:
    # fold the driver's text in so extra_mounts sees every builder it runs (quantum-data 11-15, registry-regen)
    t=cmd
    for f in re.findall(r'data/registry/([A-Za-z0-9_]+\.py)',cmd):
        q=REPO+'/data/registry/'+f
        if os.path.exists(q):t+='\n'+open(q).read()
    return t
MIR='/mnt/server4_store/zquantum/refdata/massive'   # server4 db/store raidz2; NFS 192.168.1.168:/mnt/store/... (quantum-data 11-09)
def peak(cmd):  # 11-16: log the run's peak RSS (all descendants) so mem requests are sized from measurement, not guessed
    w="import resource,subprocess,sys;r=subprocess.call(sys.argv[1],shell=True,executable='/bin/bash');print('PEAK_RSS_MB',resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss//1024,flush=True);sys.exit(r)"
    return 'python3 -c '+shlex.quote(w)+' '+shlex.quote(cmd)

def needs_s7(cmd):
    # 11-16: tradedesk fun-model moved to server7 (PVC s7b-tradedesk, same export as massive's s7bulk-tradedesk-ro): mount it only for jobs whose scripts read it
    t=scan_text(cmd)
    for f in set(re.findall(r'([A-Za-z0-9_]+\.py)',t)):
        for d in (REPO+'/data/registry/builders/',REPO+'/data/registry/'):
            if os.path.exists(d+f):t+=open(d+f).read()
    return '/mnt/s7bulk/tradedesk' in t
def pod(cmd,mem,prio,labels,extra=(),mirror=False,nodesel=None,s7=False,toler=None,tmphost=None,cpu=None,img=IMG):
    pin=bool(nodesel and 'kubernetes.io/hostname' in nodesel)   # a hostname pin replaces the worker allow-list
    return {'metadata':{'labels':labels},'spec':{**({'nodeSelector':nodesel} if nodesel else {}),**({'tolerations':toler} if toler else {}),
      'restartPolicy':'Never' if prio else 'Always','priorityClassName':{'pipe':'daily-pipeline-nopreempt','batch':'lab-batch','low':'worker-low'}.get(prio,'daily-pipeline-nopreempt'),
      'securityContext':{'runAsUser':1000,'runAsGroup':1000,'supplementalGroups':[100]},
      **({} if pin else {'affinity':{'nodeAffinity':{'requiredDuringSchedulingIgnoredDuringExecution':{'nodeSelectorTerms':[{'matchExpressions':[{'key':'kubernetes.io/hostname','operator':'In','values':BIGW if float(mem)>15 else W}]}]}}}}),
      'containers':[{'name':'w','image':img,'command':['/bin/bash','-c'],'args':[cmd],
        'env':[{'name':'HOME','value':'/tmp'},{'name':'TZ','value':'America/New_York'}],
        'volumeMounts':[{'name':'repo','mountPath':REPO},{'name':'overflow','mountPath':'/mnt/overflow'},{'name':'zpolygon','mountPath':'/mnt/store/zpolygon','readOnly':True},{'name':'tmp','mountPath':'/tmp'}]
                       +[{'name':f'x{i}','mountPath':x,'readOnly':True} for i,x in enumerate(extra)]+([{'name':'mirror','mountPath':MIR}] if mirror else [])+([{'name':'s7btd','mountPath':'/mnt/s7bulk/tradedesk','readOnly':True}] if s7 else []),
        'resources':{'requests':{'cpu':cpu or '100m','memory':f'{mem}Gi'},'limits':{'cpu':cpu or '1','memory':f'{mem}Gi'}}}],
      'volumes':[{'name':'repo','hostPath':{'path':REPO,'type':'Directory'}}]+[{'name':f'x{i}','hostPath':{'path':x,'type':'File' if os.path.isfile(x) else 'Directory'}} for i,x in enumerate(extra)]+[{'name':'overflow','nfs':{'server':'192.168.1.207','path':'/volume2/overflow'}},
                 {'name':'zpolygon','nfs':{'server':'192.168.1.42','path':'/mnt/store/zpolygon','readOnly':True}},({'name':'tmp','hostPath':{'path':tmphost,'type':'Directory'}} if tmphost else {'name':'tmp','emptyDir':{'sizeLimit':'4Gi'}})]+([{'name':'mirror','nfs':{'server':'192.168.1.168','path':'/mnt/store/zquantum/refdata/massive'}}] if mirror else [])+([{'name':'s7btd','persistentVolumeClaim':{'claimName':'s7bulk-tradedesk-ro','readOnly':True}}] if s7 else [])}}
def default_deadline(sched):
    # cluster 11-27 08:08 ET: a run that cannot place must fail so the next one gets a try (Forbid + a Pending pod blocked
    # lda-lobbying/nws-vtec 2 days). Deadline = shortest gap to the next fire - 5 min, capped at 4 h (> every observed run).
    import croniter, datetime as dt
    it = croniter.croniter(sched, dt.datetime(2026, 11, 30)); f = [it.get_next(dt.datetime) for _ in range(60)]
    return int(min(14400, min((b - a).total_seconds() for a, b in zip(f, f[1:])) - 300))
def refdata_overlay(spec):
    """12-19 (system c6d568be, Ben #system 12-18: no job reads data off the NAS): data/refdata in every pod that mounts the repo is
    the live copy on server6 fast6c; data/refdata/_snapshots stays on the NAS, mounted back inside it. NAS refdata = hourly backup
    (refdata_nas_backup.py)."""
    c=spec['containers'][0]
    if any(m['name']=='refdata' for m in c['volumeMounts']):return spec
    c['volumeMounts']+=[{'name':'refdata','mountPath':REPO+'/data/refdata'},{'name':'refsnap','mountPath':REPO+'/data/refdata/_snapshots'}]
    spec['volumes']+=[{'name':'refdata','nfs':{'server':'192.168.1.236','path':'/mnt/fast6c/massive-refdata'}},{'name':'refsnap','hostPath':{'path':REPO+'/data/refdata/_snapshots','type':'Directory'}}]
    return spec
def closure(cmd):
    """{path: text} of every repo script a job can reach: scripts named in its command or in a reached script (subprocess), and imports,
    followed to the end (12-19, system: mount a NAS volume only where a job uses it)."""
    R_=REPO+'/data/registry/';idx={};out={}
    for d in (REPO+'/src/mcp_massive/',R_+'tools/',R_,R_+'k8s/',R_+'builders/',R_+'builders/regime/',R_+'builders/regime/src/'):
        for f in (os.listdir(d) if os.path.isdir(d) else ()):
            if f.endswith(('.py','.sh')):idx.setdefault(f,[]).append(d+f)
    todo=[cmd]+[' '.join(x+'.py' for x in m.split()) for m in re.findall(r'for b in ([\w ]+); do',cmd)]
    while todo:
        t=todo.pop();n=set(re.findall(r'([A-Za-z0-9_]+\.(?:py|sh))\b',t))
        n|={x+'.py' for m in re.findall(r'(?m)(?:^|[;:\s])(?:from\s+\.?([\w\.]+)\s+import|import\s+([\w\., ]+))',t) for y in m for x in re.split(r'[,\s.]+',y) if x}
        for x in n:
            for q in idx.get(x,()):
                if q not in out:out[q]=re.sub(r'(?m)(^|\s)#[^\n"\']*$','',open(q,errors='ignore').read());todo.append(out[q])
    return out
# Reached only through a name in a docstring or an unused import (read by hand 12-19): these jobs open nothing on either mount.
NOT_USED={'regen_heavy','sec_13f_institutional','wake-macro42','wake-watchdog','wake-regen-triage'}
SNAP_W={'macro-surprise-watch','treasury-curve-evening','sp-index-membership','earnings-implied-move-1545'}   # these run snapshot_inplace for their own files, so _snapshots is mounted writable
KEEP_OVERFLOW={'sla_watchdog'}   # opens whatever path catalog.json gives for a watched dataset; some are on overflow
def nas_mounts(name,cmd):
    """(needs /mnt/overflow, reads data/refdata/_snapshots). The loop pod (snapshot_inplace, the only _snapshots writer) keeps both."""
    if name in NOT_USED:return False,False
    t=cmd+'\n'+'\n'.join(closure(cmd).values())
    return '/mnt/overflow' in t or name in KEEP_OVERFLOW, name in SNAP_W or bool(re.search(r'(?<![A-Za-z0-9])_snapshots',t))
def drop_mount(spec,vol):
    c=spec['containers'][0];c['volumeMounts']=[m for m in c['volumeMounts'] if m['name']!=vol]
    spec['volumes']=[v for v in spec['volumes'] if v['name']!=vol]
docs=[]
for j in J:
    if j['kind']!='cron':continue
    n=kname(j['name']);lab={'owner':'massive','app':n}
    docs.append({'apiVersion':'batch/v1','kind':'CronJob','metadata':{'name':n,'namespace':'massive','labels':{'owner':'massive','gen':'cron_gen'},'annotations':{'source':'server5 crontab '+j['schedule']}},
      'spec':{'schedule':j['schedule'],'timeZone':'America/New_York','concurrencyPolicy':'Forbid','startingDeadlineSeconds':STARTDL.get(j['name'],900),'successfulJobsHistoryLimit':HIST.get(j['name'],(1,2))[0],'failedJobsHistoryLimit':HIST.get(j['name'],(1,2))[1],
              'jobTemplate':{'spec':{'backoffLimit':BACKOFF.get(j['name'],0),'ttlSecondsAfterFinished':21600,'activeDeadlineSeconds':DEADLINE.get(j['name']) or default_deadline(j['schedule']),'template':pod('mkdir -p /tmp/claude-1000 && cd /tmp && '+peak(j['cmd']),j['mem'],j['prio'],lab,extra_mounts(scan_text(j['cmd'])),nodesel=NODESEL.get(j['name']),s7=needs_s7(j['cmd']),toler=TOLER.get(j['name']),tmphost=S5TMP.get(j['name']),cpu=CPU.get(j['name']),img=IMGX.get(j['name'],IMG))}}}})
def s4_dirs(cmd):
    # quantum-data refdata on server4 or server5 NFS that a job's scripts read (11-25; server5 since 12-19, day_aggs_finalize ->
    # stock_day_aggs_final_v1): [(mount path, server, export path)], each mounted read-only
    t=scan_text(cmd)
    for f in set(re.findall(r'([A-Za-z0-9_]+\.py)',t)):
        for d in (REPO+'/data/registry/builders/',REPO+'/data/registry/'):
            if os.path.exists(d+f):t+=open(d+f).read()
    Q='/zquantum/qf-data/refdata/'
    return [(m+Q+x,ip,'/mnt/store'+Q+x) for m,ip in (('/mnt/server4_store','192.168.1.168'),('/mnt/server5','192.168.1.42'))
            for x in sorted(set(re.findall(re.escape(m+Q)+r'([A-Za-z0-9_]+)/',t))-{'borrow_est_v0'})]
for dd,j in zip([d for d in docs],[j for j in J if j['kind']=='cron']):
    for t in dd['spec']['jobTemplate']['spec']['template']['spec'].get('affinity',{}).get('nodeAffinity',{}).get('requiredDuringSchedulingIgnoredDuringExecution',{}).get('nodeSelectorTerms',[]):
        for e in t['matchExpressions']:
            if e['key']=='kubernetes.io/hostname': e['values']=e['values']+EXTRAHOST.get(j['name'],[])
    if j['name'] in SPILL_S3:
        ps=dd['spec']['jobTemplate']['spec']['template']['spec'];ps.pop('nodeSelector',None)
        h={'matchExpressions':[{'key':'kubernetes.io/hostname','operator':'In','values':['server3']}]}
        ps['affinity']={'nodeAffinity':{'requiredDuringSchedulingIgnoredDuringExecution':{'nodeSelectorTerms':[h,{'matchExpressions':[{'key':'workload-tier','operator':'In','values':['batch-cpu']}]}]},
                                        'preferredDuringSchedulingIgnoredDuringExecution':[{'weight':100,'preference':h}]}}
    if j['name'] in TMPSIZE:
        for v in dd['spec']['jobTemplate']['spec']['template']['spec']['volumes']:
            if v['name']=='tmp' and 'emptyDir' in v: v['emptyDir']['sizeLimit']=TMPSIZE[j['name']]
    if j['name'] in MEMTMP:
        ps=dd['spec']['jobTemplate']['spec']['template']['spec']
        if 'server3' in str(ps.get('nodeSelector')): ps['priorityClassName']='p20-s3'   # sec_filing_events-today left server3 for the batch-cpu workers: cluster 12-30 (742b1bee, swap-full taint)
        for v in ps['volumes']:
            if v['name']=='tmp': v['emptyDir']={'medium':'Memory','sizeLimit':MEMTMP[j['name']]}
    if j['name']=='macro-surprise-watch': dd['spec']['jobTemplate']['spec']['template']['spec']['containers'][0]['resources']['requests']['memory']='512Mi'   # cluster 12-30: fits any barn worker; measured peak 152 MB; 08:28 so it reads by 08:32
    if j['name'] in EPHEM:   # cluster 844f73d5: reserve node disk for the DuckDB spill (emptyDir sizeLimit alone reserves nothing)
        es=TMPSIZE.get(j['name'],'4Gi');r=dd['spec']['jobTemplate']['spec']['template']['spec']['containers'][0]['resources']
        r['requests']['ephemeral-storage']=es;r['limits']['ephemeral-storage']=es
    if '/mnt/fast/shared/' in j['cmd']:   # server5 exports /mnt/fast/shared to 192.168.0.0/23 (showmount 12-10); mind_qa reads mind's k8s logs there
        sp=dd['spec']['jobTemplate']['spec']['template']['spec']
        sp['containers'][0]['volumeMounts'].append({'name':'fastshared','mountPath':'/mnt/fast/shared','readOnly':True})
        sp['volumes'].append({'name':'fastshared','nfs':{'server':'192.168.1.42','path':'/mnt/fast/shared','readOnly':True}})
    for i,x in enumerate(sorted(set(re.findall(r'/mnt/db/quantum/qf-data/asof/([A-Za-z0-9_]+)',j['cmd'])))):   # one as-of store dir, read-only:
        sp=dd['spec']['jobTemplate']['spec']['template']['spec']   # server4 /mnt/mongodb (= /mnt/db on server5), e.g. levinv_splice (12-20)
        sp['containers'][0]['volumeMounts'].append({'name':f'asofdb{i}','mountPath':'/mnt/db/quantum/qf-data/asof/'+x,'readOnly':True})
        sp['volumes'].append({'name':f'asofdb{i}','nfs':{'server':'192.168.1.168','path':'/mnt/mongodb/quantum/qf-data/asof/'+x,'readOnly':True}})
    for i,(mp,ip,ex) in enumerate(s4_dirs(j['cmd'])):
        sp=dd['spec']['jobTemplate']['spec']['template']['spec']
        sp['containers'][0]['volumeMounts'].append({'name':f's4q{i}','mountPath':mp,'readOnly':True})
        sp['volumes'].append({'name':f's4q{i}','nfs':{'server':ip,'path':ex,'readOnly':True}})
# 12-16: a preempted pod (DisruptionTarget) is not a failure: replace it instead of spending backoffLimit 0
# (courtlistener-bk-ch11 failed BackoffLimitExceeded 14:20Z after a preemption on worker11; qd CronJobs already do this).
for d in docs:
    js=d['spec']['jobTemplate']['spec']
    if js['template']['spec'].get('restartPolicy')=='Never':
        js['podFailurePolicy']={'rules':[{'action':'Ignore','onPodConditions':[{'type':'DisruptionTarget','status':'True'}]}]}
        js['podReplacementPolicy']='Failed'
def no_self_nfs(spec):
    """12-23 (cluster f283eecd): a server5 pod that mounts server5's own NFS export can deadlock the host (server6 did, 21:55 ET): same path as hostPath."""
    if (spec.get('nodeSelector') or {}).get('kubernetes.io/hostname')!='server5': return
    for v in spec['volumes']:
        if v.get('nfs',{}).get('server')=='192.168.1.42': p=v.pop('nfs')['path'];v['hostPath']={'path':p,'type':'Directory'}
for d in docs: no_self_nfs(d['spec']['jobTemplate']['spec']['template']['spec'])
CODE_S6={j['name'] for j in J}   # repo root from server6 (12-19, system 9c232602); the loop pod still mounts the NAS checkout
def code_s6(spec):
    """Repo root = the deployed commit on server6, read-only (tools/deploy_code_s6.sh); data/ comes from the NAS, .cache from server6 massive-state.
    .env = secret massive/massive-env, only the keys the jobs use (tools/massive_env_secret.sh; rerun it when a key in .env changes)."""
    c=spec['containers'][0];v=next(v for v in spec['volumes'] if v['name']=='repo');v.clear();v.update(name='repo',nfs={'server':'192.168.1.236','path':'/mnt/fast6c/massive-code'})
    m=next(m for m in c['volumeMounts'] if m['name']=='repo');m['readOnly']=True;i=c['volumeMounts'].index(m)+1
    c['volumeMounts'][i:i]=[{'name':'data','mountPath':REPO+'/data'},{'name':'cache','mountPath':REPO+'/.cache'},{'name':'env','mountPath':REPO+'/.env','subPath':'.env','readOnly':True}]
    spec['volumes']+=[{'name':'data','hostPath':{'path':REPO+'/data','type':'Directory'}},{'name':'cache','nfs':{'server':'192.168.1.236','path':'/mnt/fast6c/massive-state/cache'}},{'name':'env','secret':{'secretName':'massive-env'}}]
# .cache = server6 fast6c/massive-state/cache from 12-20 (system bb1f68e3 part 2); loop row cache_backup copies it back to the NAS .cache hourly.
# data/ from server6 (12-19, system 55ec0853): jobs that read no registry state and no .cache mount massive-state/jobdata as data/,
# read-only: registry = the deployed commit's tracked files (tools/deploy_code_s6.sh), refdata = the server6 overlay. No NAS data/.cache.
# ⚠️ builders/regime/data (a symlink to ../../../refdata) does not resolve there. Old specs: k8s/data_s6_undo/.
DATA_S6={'levinv_map','deribit_snapshots','kr_crypto_premium','defillama_vintages','apis_snapshot_pit_light','crypto_fng','earnings_event_extended_hours_px','crypto_day_capture-late','factor_returns','mind-earnings-factors-vintages','earnings_ah_screen','apis_snapshot_pit','option-contracts-asof','ibkr_shortable','build_stock_day_aggs_adj','resort_day_aggs_unadj','refresh_cboe-evening','crypto_day_capture','ticker-details-pit','sec_13dg_stakes','iborrowdesk_daily'}
def data_s6(spec):
    c=spec['containers'][0]
    v=next(v for v in spec['volumes'] if v['name']=='data');v.clear();v.update(name='data',nfs={'server':'192.168.1.236','path':'/mnt/fast6c/massive-state/jobdata','readOnly':True})
    next(m for m in c['volumeMounts'] if m['name']=='data')['readOnly']=True
    drop_mount(spec,'cache')
APIS_KEY='/mnt/nas/data/code/apis/jobs-api/.env.secret'
def apis_key(spec):
    """The apis key file comes from secret massive/apis-proxy-key (tools/apis_key_secret.sh; apis 2ec9d318), so it needs no NAS mount."""
    c=spec['containers'][0]
    for v in spec['volumes']:
        if v.get('hostPath',{}).get('path')==APIS_KEY:
            n=v['name'];v.clear();v.update(name=n,secret={'secretName':'apis-proxy-key'})
            m=next(m for m in c['volumeMounts'] if m['name']==n);m['subPath']='.env.secret';m['readOnly']=True
KEPT=[]
for d,j in zip(docs,[j for j in J if j['kind']=='cron']):
    sp=d['spec']['jobTemplate']['spec']['template']['spec'];refdata_overlay(sp);ov,sn=nas_mounts(j['name'],j['cmd'])
    if not ov:drop_mount(sp,'overflow')
    if not sn:drop_mount(sp,'refsnap')
    elif j['name'] not in SNAP_W:next(m for m in sp['containers'][0]['volumeMounts'] if m['name']=='refsnap')['readOnly']=True
    if j['name'] in CODE_S6:code_s6(sp)
    if j['name'] in DATA_S6:data_s6(sp)
    if j['name']!='registry-regen':apis_key(sp)   # it mounts all of code/apis anyway
    KEPT.append((j['name'],ov,sn))
open(H+'/massive-cron.yaml','w').write('# GENERATED by cron_gen.py yaml from jobs.tsv - edit jobs.tsv, not this file\n'+yaml.safe_dump_all(docs,sort_keys=False,width=1000))
L=[j for j in J if j['kind']=='loop']
if L:
    # one loop pod: each entry fires when its cron expression matches the current ET minute (croniter-free: minute/hour/dow fields only)
    py=open(H+'/loop_runner.py').read()
    spec='\n'.join(f"{j['schedule']}\t{j['cmd']}" for j in L)
    lab={'owner':'massive','app':'massive-loop'}
    p=pod('python3 /mnt/nas/data/code/forks/mcp_polygon/data/registry/k8s/loop_runner.py /mnt/nas/data/code/forks/mcp_polygon/data/registry/k8s/jobs.tsv',
          max(float(j['mem']) for j in L)+1,None,lab,(lambda u:sorted(o for o in u if not any(o.startswith(x+'/') for x in u)))({x for j in L for x in extra_mounts(j['cmd'])}),mirror=any('refdata_mirror' in j['cmd'] for j in L))
    # hand-added loop extras (11-15/11-16), kept here so a regenerate never drops them: borrow_est_v0 (server4 NFS, borrow_rule/htb5_ok),
    # server7 tradedesk PVCs (cluster-made, soft mounts; desk writers moved off the NAS), and cluster's zoo-probe hold toleration (worker18)
    c=p['spec']['containers'][0]
    c['volumeMounts']+=[{'name':'borrow','mountPath':'/mnt/server4_store/zquantum/qf-data/refdata/borrow_est_v0','readOnly':True},
                        {'name':'s7td','mountPath':'/mnt/s7hot/hot-cache/tradedesk','readOnly':True},
                        {'name':'s7btd','mountPath':'/mnt/s7bulk/tradedesk','readOnly':True}]
    p['spec']['volumes']+=[{'name':'borrow','nfs':{'server':'192.168.1.168','path':'/mnt/store/zquantum/qf-data/refdata/borrow_est_v0','readOnly':True}},
                           {'name':'s7td','persistentVolumeClaim':{'claimName':'s7hot-tradedesk-ro','readOnly':True}},
                           {'name':'s7btd','persistentVolumeClaim':{'claimName':'s7bulk-tradedesk-ro','readOnly':True}}]
    # 12-20 (system bb1f68e3 part 2): .cache = server6 massive-state/cache over the repo's NAS .cache; the NAS .cache stays at /nas-cache
    # as the hourly backup target of row cache_backup (cache_copy.py reversed).
    c['volumeMounts']+=[{'name':'cache','mountPath':REPO+'/.cache'},{'name':'nascache','mountPath':'/nas-cache'}]
    p['spec']['volumes']+=[{'name':'cache','nfs':{'server':'192.168.1.236','path':'/mnt/fast6c/massive-state/cache'}},
                           {'name':'nascache','hostPath':{'path':REPO+'/.cache','type':'Directory'}}]
    p['spec']['tolerations']=[{'key':'cluster/hold','operator':'Equal','value':'zoo-probe','effect':'NoSchedule'}]
    refdata_overlay(p['spec'])
    dep={'apiVersion':'apps/v1','kind':'Deployment','metadata':{'name':'massive-loop','namespace':'massive','labels':{'owner':'massive','gen':'cron_gen'}},
         'spec':{'replicas':1,'strategy':{'type':'Recreate'},'selector':{'matchLabels':lab},'template':p}}
    open(H+'/massive-loop.yaml','w').write('# GENERATED by cron_gen.py yaml from jobs.tsv (kind=loop rows)\n'+yaml.safe_dump(dep,sort_keys=False,width=1000))
print('cronjobs',len(docs),'loop entries',len(L),'held',sum(j['kind']=='hold' for j in J))
print('overflow kept:',[n for n,o,s in KEPT if o]);print('_snapshots kept read-only:',[n for n,o,s in KEPT if s])
