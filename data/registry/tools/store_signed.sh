#!/bin/bash
# store_signed.sh <full sha>: rc 0 only when quantum-reviewer's log signs this exact quantum-feed commit. Every store-data /
# publisher-replay roll script calls it before it patches anything (dfec7db61 went live unreviewed, 2026-12-28 23:53 ET).
S=$1; Q=${QF_REVIEWER_REPO:-/mnt/nas/data/code/quantum-reviewer}
[[ $S =~ ^[0-9a-f]{40}$ ]] || { echo "store_signed: need the full sha"; exit 2; }
L=$(timeout 30 git -C "$Q" log --since="30 days ago" --format='%h %s' | grep -E "\b${S:0:9}[0-9a-f]*\b" | grep -iE '\bsigned\b' | grep -viE 'not signed|unsigned|refused|withdrawn')
[ -n "$L" ] && { echo "signed: $(head -1 <<<"$L")"; exit 0; }
echo "NOT SIGNED: no quantum-reviewer commit signs ${S:0:9}. Ask it for a review; do not roll."; exit 1
