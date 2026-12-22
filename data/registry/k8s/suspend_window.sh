#!/bin/sh
# Suspend (true) or resume (false) every massive barn Job labelled owner=massive that is still running.
# cluster 2026-11-04: Jobs reading server5's /mnt/store over NFS must stay off weekdays 07:30-16:30 ET (Ben: it starved NATS).
# Called from server5 crontab at 07:25 and 16:35 Mon-Fri. Usage: suspend_window.sh true|false
K=/mnt/nas/data/code/server_admin/k8s-credentials/clusters/barn-cluster.yaml
for j in massive-stock-spread-fill1219 massive-stock-spread-v2 massive-official-oc massive-stock-spread-v2-pre2020; do
  kubectl --kubeconfig=$K -n default get job "$j" >/dev/null 2>&1 || continue
  kubectl --kubeconfig=$K -n default patch job "$j" --type=merge -p "{\"spec\":{\"suspend\":$1}}"
done
