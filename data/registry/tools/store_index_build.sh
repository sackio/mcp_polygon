#!/usr/bin/env bash
# Build the store's read indexes for the next code version off the live pod, on server3 under cluster's terms (843dcc0a, plan:P20):
# p20-s3, 1 CPU (server3 rarely has 2 unreserved), request = limit = 16Gi, 900 s, no write to server3's disk (scratch in RAM, read-only root), Job deleted at the end.
# Stores already built for their current files are skipped, so rerun it shortly before the restart; then it removes outdated copies.
# usage: store_index_build.sh <code sha dir under qf-store-code> [<out dir name>, default f6]     exit 0 = all 11 match the current files
set -uo pipefail
CODE=/mnt/nas/data/quantum/qf-store-code/$1; OUT=/mnt/db/quantum/qf-data/store-index-prebuild/${2:-f6}
REG=/mnt/nas/data/code/forks/mcp_polygon/data; J=massive-store-index-build; NS=quantum-feed
export KUBECONFIG=/mnt/nas/data/code/server_admin/k8s-credentials/clusters/barn-cluster.yaml
[ -d "$CODE" ] && [ -d "$OUT" ] || { echo "missing $CODE or $OUT"; exit 2; }
python3 - "$CODE" "$OUT" "$REG" $J $NS > /tmp/claude-1000/$J.json <<'P' || exit 2
import json,sys
sys.path.insert(0, sys.argv[3]+'/registry/tools'); import store_warm as W
code,out,reg,job,ns=sys.argv[1:]; V='/mnt/nas/data/code/quantum-feed'; T=reg+'/registry/tools/store_index_prebuild.py'
stores=' '.join(f'{n}:{c}' for n,c,_ in reversed(W.S))   # small ones first; one process each, so none starts with another's memory
sh=f'''bad=0; for s in {stores}; do python3 -u -W ignore {T} /out $s | grep -E "^BUILT" || {{ echo "FAILED $s"; bad=1; }}; done; exit $bad'''
v=lambda n,p: {'name':n,'hostPath':{'path':p,'type':'Directory'}}; lab={'owner':'massive','arm-of':'none'}
print(json.dumps({'apiVersion':'batch/v1','kind':'Job','metadata':{'name':job,'namespace':ns,'labels':lab},'spec':{'backoffLimit':0,'activeDeadlineSeconds':900,'ttlSecondsAfterFinished':3600,'template':{'metadata':{'labels':lab},'spec':{
 'restartPolicy':'Never','priorityClassName':'p20-s3','nodeSelector':{'kubernetes.io/hostname':'server3'},'tolerations':[{'key':'cluster.barn/batch-avoid','operator':'Exists'}],
 'securityContext':{'runAsUser':1000,'runAsGroup':1000,'fsGroup':1000},
 'volumes':[v('asof','/mnt/db/quantum/qf-data/asof'),v('registry',reg),v('code',code),v('out',out),{'name':'tmp','emptyDir':{'medium':'Memory','sizeLimit':'6Gi'}}],
 'containers':[{'name':'b','image':'192.168.1.207:5050/vbt-env:2026-09-10-rust','command':['bash','-c',sh],
  'securityContext':{'readOnlyRootFilesystem':True,'allowPrivilegeEscalation':False},
  'env':[{'name':a,'value':b} for a,b in (('PYTHONPATH',V+'/crates/qf-data/pipeline'),('QF_REGISTRY_V0',reg+'/registry/registry_v0.json'),('QF_ASOF_STORE','/mnt/db/quantum/qf-data/asof'),('QF_DUCKDB_MEM','7000MB'),('QF_DUCKDB_THREADS','2'),('PAR','1'),('HOME','/tmp'),('PYTHONDONTWRITEBYTECODE','1'),('MALLOC_ARENA_MAX','2'),('ARROW_DEFAULT_MEMORY_POOL','system'))],
  'resources':{'requests':{'cpu':'1','memory':'16Gi'},'limits':{'cpu':'1','memory':'16Gi'}},
  'volumeMounts':[{'name':'asof','mountPath':'/mnt/db/quantum/qf-data/asof','readOnly':True},{'name':'registry','mountPath':reg,'readOnly':True},{'name':'code','mountPath':V,'readOnly':True},{'name':'out','mountPath':'/out'},{'name':'tmp','mountPath':'/tmp'}]}]}}}}))
P
kubectl create -f /tmp/claude-1000/$J.json 2>&1 | grep -v Warning
for i in $(seq 15); do s=$(kubectl -n $NS get pod -l job-name=$J --no-headers -o wide 2>/dev/null); grep -qE 'Running|Completed|Error|OOM' <<<"$s" && break; sleep 4; done; echo "$s"
grep -qE 'Running|Completed|Error|OOM' <<<"$s" || { kubectl -n $NS describe pod -l job-name=$J | tail -4; kubectl -n $NS get job $J --no-headers; kubectl -n $NS delete job $J --wait=false; exit 3; }
timeout 960 /mnt/nas/data/code/scripts/wait-for job:$NS/$J; echo "wait rc=$?"
kubectl -n $NS logs job/$J --tail=60
kubectl -n $NS get pod -l job-name=$J -o jsonpath='{.items[0].status.containerStatuses[0].state}{"\n"}'
kubectl -n $NS delete job $J --wait=false
# match against the files as this host sees them (server3 caches file times for up to 10 min)
PYTHONPATH=$CODE/crates/qf-data/pipeline QF_REGISTRY_V0=$REG/registry/registry_v0.json QF_ASOF_STORE=/mnt/db/quantum/qf-data/asof python3 -W ignore - "$OUT" $REG/registry/tools <<'P'
import os,shutil,sys
sys.path.insert(0,sys.argv[2]); import store_warm as W, store_index_copyin as C
from qfdata.asof import store_index as SI
out=sys.argv[1]; os.listdir(out); miss=[]; keep=set(); mb=0
for n,c,_ in W.S:
    C.fresh(n); d=os.path.basename(SI._path(n,SI.generation(n))); keep.add(d)
    if os.path.exists(f'{out}/{d}/key-{c}.arrow'): mb+=sum(x.stat().st_size for x in os.scandir(f'{out}/{d}'))>>20
    else: miss.append(n)
for d in os.listdir(out):
    if d not in keep and d.split('@')[0] in {n for n,_,_ in W.S}: shutil.rmtree(f'{out}/{d}'); print('removed outdated',d)
print(f'MISSING {miss}' if miss else 'ALL 11 MATCH', f'{mb} MB'); sys.exit(bool(miss))
P
