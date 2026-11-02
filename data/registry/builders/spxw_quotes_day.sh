#!/bin/bash
d=$1; OUT=/mnt/nas/data/code/forks/mcp_polygon/data/refdata/spxw_0dte_quotes
[ -s $OUT/$d.parquet ] && exit 0
yymmdd=$(date -d $d +%y%m%d)
read lo hi < <(python3 -c "
from datetime import datetime;from zoneinfo import ZoneInfo
z=ZoneInfo('America/New_York');f=lambda h,m:int(datetime.fromisoformat('$d').replace(hour=h,minute=m,tzinfo=z).timestamp())*10**9
print(f(12,30),f(16,15))")
cl=$(python3 -c "
import pandas as pd;s=pd.read_parquet('/mnt/nas/data/code/forks/mcp_polygon/data/refdata/spx_daily_cboe.parquet');s['date']=s['date'].astype(str).str[:10]
print(int(s[s.date<='$d'].spx.iloc[-1]))")
nice -n 19 python3 /tmp/qx/dl.py $d 2>/tmp/qx/log/$d.err | gzip -dc | LC_ALL=C grep -a "^O:SPXW$yymmdd" | LC_ALL=C awk -F, -v lo=$lo -v hi=$hi -v c=$cl '$9>=lo && $9<=hi {k=substr($1,length($1)-7)/1000; if (k>=c-400 && k<=c+400) print}' > /tmp/qx/raw/$d.csv
echo "$d done rows=$(wc -l < /tmp/qx/raw/$d.csv) $(date +%T)" >> /tmp/qx/log/progress.txt
