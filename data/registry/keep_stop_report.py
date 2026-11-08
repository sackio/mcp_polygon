"""keep_stop_report: one row per registered dataset, built by recurring work or not, with size, growth, compute, named readers and a keep/stop/
on-demand/shrink call. Written for Ben's 11-07 question via quantum-navigator ("are we producing datasets we don't need to keep?"). Calls are
SUGGESTIONS; nothing is stopped by this script.
Inputs: catalog.json (rows/bytes/mtime/range), meta.json + external.json (builder/refresh/consumers), server5 crontab, broker schedules
(owner massive), refresh_misc.py / derive.py / refresh_cboe.py, k8s CronJobs named massive-*, .cache/builder_sizes.log (/usr/bin/time -v).
Reader evidence: `git grep -wF` of every dataset name over CODE files (py/rs/ts/js/sql/sh/yaml/toml/ipynb, not markdown) in the consumer repos
below; this repo (the supplier) is excluded. A hit is a file that names the dataset, not proof it is read at run time.
Usage: keep_stop_report.py OUTDIR  -> OUTDIR/keep_stop.csv + keep_stop.html"""
import json,os,re,subprocess,sys,glob,collections,urllib.request,html,datetime as dt
R='/mnt/nas/data/code/forks/mcp_polygon/';G=R+'data/registry/';OUT=sys.argv[1]
cat=json.load(open(G+'catalog.json'))['datasets']
meta=json.load(open(G+'meta.json'));ext={x['name']:x for x in json.load(open(G+'external.json'))}
info=lambda n:meta.get(n) or ext.get(n) or {}
# ---- recurring sources
cron=subprocess.run(['crontab','-l'],capture_output=True,text=True).stdout
cron='\n'.join(l for l in cron.splitlines() if l.strip() and not l.lstrip().startswith('#'))
lists={'refresh_misc':open(G+'refresh_misc.py').read(),'derive':open(G+'derive.py').read(),'refresh_cboe':open(G+'refresh_cboe.py').read()}
try:
    s=json.load(urllib.request.urlopen('http://192.168.1.168:3030/schedules?owner=massive',timeout=30));s=s.get('schedules',s) if isinstance(s,dict) else s
    lists['broker']='\n'.join(str(x.get('content','')) for x in s)
except Exception as e:print('schedules FAIL',e)
K='/mnt/nas/data/code/server_admin/k8s-credentials/clusters/barn-cluster.yaml'
try:
    j=json.loads(subprocess.run(['kubectl','--kubeconfig',K,'get','cronjobs','-A','-o','json'],capture_output=True,text=True,timeout=60).stdout)
    lists['k8s']='\n'.join(json.dumps(x['spec']) for x in j['items'] if x['metadata']['name'].startswith('massive-') and not x['spec'].get('suspend'))
except Exception as e:print('k8s FAIL',e)
def scripts(b):return set(re.findall(r'([\w\-]+\.(?:py|sh))',b or ''))
def recurring(n,b):
    w=[]
    for sc in scripts(b):
        if re.search(r'\b'+re.escape(sc),cron):w.append('cron')
        for k,t in lists.items():
            if re.search(r'\b'+re.escape(sc),t):w.append(k)
    return sorted(set(w))
# ---- compute timings
tm={}
try:
    t=open(R+'.cache/builder_sizes.log').read()
    for blk in t.split('Command being timed:')[1:]:
        cmd=re.search(r'"([^"]+)"',blk);el=re.search(r'Elapsed \(wall clock\) time \(h:mm:ss or m:ss\): ([\d:.]+)',blk);mx=re.search(r'Maximum resident set size \(kbytes\): (\d+)',blk)
        if cmd and el:
            p=[float(x) for x in el.group(1).split(':')];sec=sum(v*60**i for i,v in enumerate(reversed(p)))
            for sc in scripts(cmd.group(1)):tm[sc]=(sec,int(mx.group(1))//1024 if mx else None)
except FileNotFoundError:pass
# ---- reader evidence
REPOS=sorted(set(glob.glob('/mnt/nas/data/code/tradedesk')+glob.glob('/mnt/nas/data/code/quantum*')+glob.glob('/mnt/nas/data/code/mind')
    +glob.glob('/mnt/nas/data/code/vbt*')+glob.glob('/mnt/nas/data/code/bellwether*')+glob.glob('/mnt/nas/data/code/finlit*')))
REPOS=[r for r in REPOS if os.path.isdir(r+'/.git')]
names=[d['name'] for d in cat]
pf=OUT+'/names.txt';open(pf,'w').write('\n'.join(names)+'\n')
hits=collections.defaultdict(lambda:collections.defaultdict(int))
for r in REPOS:
    p=subprocess.run(['git','-C',r,'grep','-lwF','-f',pf,'--','*.py','*.rs','*.ts','*.js','*.sql','*.sh','*.yaml','*.yml','*.toml','*.ipynb'],capture_output=True,text=True,timeout=900)
    files=p.stdout.split()
    if not files:continue
    z=subprocess.run(['git','-C',r,'grep','-owF','-f',pf,'--']+files,capture_output=True,text=True,timeout=900)
    seen=set()
    for line in z.stdout.splitlines():
        f,_,nm=line.partition(':')
        if (f,nm) in seen:continue
        seen.add((f,nm));hits[nm][os.path.basename(r)]+=1
os.remove(pf)
# ---- rows
today=dt.date.today();rows=[]
for d in cat:
    n=d['name'];i=info(n);b=i.get('builder') or '';rec=recurring(n,b)
    if not rec and re.search(r'daily|nightly|hourly|weekly|cron|every',str(i.get('refresh') or d.get('refresh') or ''),re.I):rec=['refresh text only']
    gb=(d.get('bytes') or 0)/1e9
    days=None
    try:
        a,z=dt.date.fromisoformat(str(d['min'])[:10]),dt.date.fromisoformat(str(d['max'])[:10]);days=max((z-a).days,1)
    except Exception:pass
    growth=round(gb/days,4) if (days and rec and not d.get('frozen')) else 0.0
    t=[tm[s] for s in scripts(b) if s in tm]
    comp='%.0fs/run, %s MB peak'%(t[0][0],t[0][1]) if t else 'unmeasured'
    h=hits.get(n,{});nread=sum(h.values())
    ev='; '.join('%s:%d files'%(k,v) for k,v in sorted(h.items(),key=lambda x:-x[1]))
    owner=d.get('owner') or i.get('owner') or ''
    if not h and rec:call='stop?' if gb<1 else 'on-demand?'
    elif not h and not rec:call='on-demand?' if gb>=1 else 'keep (static, small)'
    elif gb>=20 and nread<=2:call='shrink?'
    else:call='keep'
    if owner and owner!='massive' and not owner.startswith('massive'):call+=' (owner %s decides)'%owner
    rows.append(dict(name=n,owner=owner,gb_total=round(gb,3),gb_per_day=growth,rows=d.get('rows'),mtime=str(d.get('mtime',''))[:10],
        recurring=','.join(rec),builder=b[:90],compute=comp,code_readers=ev,meta_consumers=str(i.get('consumers') or d.get('consumers') or '')[:120],
        on_demand_cost=comp if t else 'unmeasured',call=call))
import csv
order={'stop?':0,'on-demand?':1,'shrink?':2,'keep (static, small)':3,'keep':4}
rows.sort(key=lambda r:(order.get(r['call'].split(' (')[0],9),-r['gb_total']))
with open(OUT+'/keep_stop.csv','w',newline='') as f:
    w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
cols=list(rows[0]);tot=sum(r['gb_total'] for r in rows);rec_n=sum(1 for r in rows if r['recurring'])
cnt=collections.Counter(r['call'].split(' (')[0] for r in rows);gbc=collections.defaultdict(float)
for r in rows:gbc[r['call'].split(' (')[0]]+=r['gb_total']
summ='%d datasets, %.1f GB; %d recurring. Calls: %s. Reader evidence = code files naming the dataset in %s (markdown excluded).'%(len(rows),tot,rec_n,
    ', '.join('%s %d (%.1f GB)'%(k,v,gbc[k]) for k,v in cnt.most_common()),', '.join(os.path.basename(r) for r in REPOS))
h=['<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><title>Dataset keep/stop</title>',
 '<style>:root{--bg:#fff;--fg:#1a1a1a;--mu:#666;--bd:#ddd;--hd:#f4f4f4}@media (prefers-color-scheme:dark){:root{--bg:#141414;--fg:#e8e8e8;--mu:#999;--bd:#333;--hd:#1f1f1f}}',
 'body{background:var(--bg);color:var(--fg);font:13px/1.4 system-ui,sans-serif;margin:16px}table{border-collapse:collapse;width:100%}th,td{border-bottom:1px solid var(--bd);padding:4px 6px;text-align:left;vertical-align:top}',
 'th{background:var(--hd);position:sticky;top:0}.w{overflow-x:auto}p{color:var(--mu)}</style>',
 '<h1>Dataset keep/stop table</h1><p>Generated %s by massive (keep_stop_report.py). Calls ending in ? are suggestions; Ben decides; nothing has been stopped.</p><p>%s</p>'%(dt.datetime.now().strftime('%Y-%m-%d %H:%M'),html.escape(summ)),
 '<div class=w><table><tr>'+''.join('<th>%s</th>'%c for c in cols)+'</tr>']
for r in rows:h.append('<tr>'+''.join('<td>%s</td>'%html.escape(str(r[c])) for c in cols)+'</tr>')
h.append('</table></div>');open(OUT+'/keep_stop.html','w').write('\n'.join(h))
print(summ)
