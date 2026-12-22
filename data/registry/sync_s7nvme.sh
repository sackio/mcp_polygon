#!/bin/sh
# Mirror hot read sets to server7's NVMe (192.168.0.90:/mnt/s7nvme/massive, NFS-exported to the /23).
# Agreed with cluster 2026-10-24 (ceiling ~0.8 TB, one drive, NO redundancy: mirrors only, originals stay put).
# server5 side at ionice -c3; never during weekday RTH. Cron: 30 3 * * * (after the previous day's vendor files land).
set -u
case "$(TZ=America/New_York date +%u%H%M)" in [1-5]09[3-5]?|[1-5]1[0-5]??) echo "RTH, skipping"; exit 0;; esac
D=ben@192.168.0.90:/mnt/s7disk/n2/massive  # write via the drive (92 MB/s vs 39 via the union); readers use /mnt/s7nvme/massive, same files
R="ionice -c3 nice -n 19 rsync -a --delete --partial --bwlimit=15M -e 'ssh -p 4999 -o BatchMode=yes'"
ssh -p 4999 -o BatchMode=yes ben@192.168.0.90 "mkdir -p /mnt/s7disk/n2/massive/zpolygon/us_stocks_sip /mnt/s7disk/n2/massive/zpolygon/us_options_opra /mnt/s7disk/n2/massive/refdata"
eval $R /mnt/store/zpolygon/us_stocks_sip/minute_aggs_v1/ $D/zpolygon/us_stocks_sip/minute_aggs_v1/
eval $R /mnt/store/zpolygon/us_options_opra/day_aggs_v1/ $D/zpolygon/us_options_opra/day_aggs_v1/
eval $R /mnt/store/zpolygon/us_options_opra/minute_aggs_v1/ $D/zpolygon/us_options_opra/minute_aggs_v1/
eval ${R/--bwlimit=15M/--bwlimit=5M} --exclude=_stage/ --exclude='*.part' /mnt/nas/data/code/forks/mcp_polygon/data/refdata/ $D/refdata/
echo "done $(date -Is)"
