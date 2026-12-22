#!/bin/sh
# nfs_bytes.sh <label>: NFS bytes this node has read/written per server6 mount since mounting (/proc/self/mountstats).
# Run before and after a job and subtract. Pods on one node that mount the same export can share the counter, so the difference is an upper bound.
awk -v l="$1" '/^device /{d=$2; on=(d ~ /massive-refdata/)} on && $1=="bytes:"{printf "NFS_BYTES %s %s read %s written %s\n", l, d, $6, $7; n=1} END{if(!n) print "NFS_BYTES " l " no massive-refdata mount found"}' /proc/self/mountstats
