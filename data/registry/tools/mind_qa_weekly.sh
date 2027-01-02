#!/bin/bash
# weekly run of builders/mind_qa.py in the CronJob's own pod spec (it alone mounts mind's logs and tradedesk's folder)
export KUBECONFIG=~/.kube/barn-cluster.yaml; N=massive-mind-qa-weekly-$(date +%m%d%H%M)
kubectl -n massive get cronjob massive-mind-qa -o json | python3 -c '
import json,sys
c=json.load(sys.stdin);s=c["spec"]["jobTemplate"]["spec"];t=json.dumps(s)
assert "mind_qa.py daily" in t
s=json.loads(t.replace("mind_qa.py daily","mind_qa.py weekly"));s["ttlSecondsAfterFinished"]=86400
print(json.dumps(dict(apiVersion="batch/v1",kind="Job",metadata=dict(name=sys.argv[1],namespace="massive",labels=c["spec"]["jobTemplate"].get("metadata",{}).get("labels",{})),spec=s)))' $N | kubectl apply -f - || exit 1
for i in $(seq 50); do s=$(kubectl -n massive get job $N -o jsonpath='{.status.succeeded}{.status.failed}'); [ -n "$s" ] && break; sleep 5; done
kubectl -n massive get job $N; kubectl -n massive logs job/$N --tail=20; tail -n1 /mnt/nas/data/code/forks/mcp_polygon/.cache/mind_qa/log.jsonl
