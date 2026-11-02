#!/bin/bash
# Pause (stop) / resume (cont) long server5 backfills during RTH. Ben: "server 5 is primarily for the live engine".
# PIDs listed one per line in .cache/offhours.pids; only signals PIDs whose cmdline is a registry builder.
# cron: 30 8 * * 1-5 stop ; 30 16 * * 1-5 cont
F=/mnt/nas/data/code/forks/mcp_polygon/.cache/offhours.pids
[ -f "$F" ] || exit 0
sig=$([ "$1" = stop ] && echo STOP || echo CONT)
keep=()
while read -r p; do
  [ -n "$p" ] && tr '\0' ' ' < /proc/$p/cmdline 2>/dev/null | grep -q 'registry/builders\|builders/' || continue
  kill -$sig "$p" && keep+=("$p")
done < "$F"
printf '%s\n' "${keep[@]}" > "$F"
echo "$(date '+%F %T') $1 ${keep[*]}"
