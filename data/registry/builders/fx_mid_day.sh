#!/bin/bash
d=$1
[ -s /tmp/fxq/out/$d.parquet ] && exit 0
nice -n 19 python3 /tmp/fxq/dl.py $d 2>/tmp/fxq/log/$d.err | gzip -dc | LC_ALL=C grep -a -E "^C:(EUR-USD|GBP-USD|AUD-USD|NZD-USD|USD-CAD|USD-CHF|USD-JPY)," > /tmp/fxq/out/$d.csv
nice -n 19 python3 /tmp/fxq/rs.py $d && rm -f /tmp/fxq/out/$d.csv
echo "$d $(date +%T)" >> /tmp/fxq/log/progress.txt
