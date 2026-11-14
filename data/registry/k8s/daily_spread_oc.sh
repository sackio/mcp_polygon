#!/bin/bash
# Daily catch-up (barn CronJob massive-spread-oc-daily, server3, 16:40 ET Mon-Fri): spread v1 + v2 and official open/close for
# the last 10 calendar days (each builder skips days already sharded), then merge. Quote/trade files for day D land on server5
# 02:00-06:00 ET on D+1, so D is picked up the afternoon of D+1 (after the 07:30-16:30 no-server5-NFS window).
set -uo pipefail
cd /mnt/nas/data/code/forks/mcp_polygon
exec > >(tee -a .cache/daily_spread_oc.log) 2>&1; echo "== $(date) daily_spread_oc start"   # durable log on NAS
A=$(date -d '10 days ago' +%F); B=$(date +%F); mkdir -p /tmp/spa
python3 -u data/registry/builders/stock_spread_daily.py $A $B && python3 -u data/registry/builders/stock_spread_daily.py merge
SS_V2=1 python3 -u data/registry/builders/stock_spread_daily.py $A $B && SS_V2=1 python3 -u data/registry/builders/stock_spread_daily.py merge
# stock_spread_fwd_daily_v1 (lab-11 11-12): FWD-TICKERS names absent from that day's v2 shard; needs the ctl mount
# universe = FWD-TICKERS + lab-11 residual extras (11-14)
cat /mnt/nas/data/quantum/lab/gpusearch/ctl/FWD-TICKERS.txt data/refdata/stock_spread_fwd_extra_tickers.txt | grep -v '^#' | sort -u > /tmp/spa/fwd_universe.txt
SE_NAME=stock_spread_fwd_daily_v1 SE_EXCL_SH=data/refdata/_shards_stock_spread_v2 python3 -u data/registry/builders/stock_spread_etf.py /tmp/spa/fwd_universe.txt $A $B && SE_NAME=stock_spread_fwd_daily_v1 python3 -u data/registry/builders/stock_spread_etf.py merge
python3 -u data/registry/builders/stock_official_open_close.py $A $B && python3 -u data/registry/builders/stock_official_open_close.py merge
