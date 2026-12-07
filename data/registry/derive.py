#!/usr/bin/env python3
"""Derived projections that must stay structural (regenerate after refdata_refresh; run: python3 data/registry/derive.py)."""
import pyarrow.parquet as pq,os
D=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','refdata')
t=pq.read_table(D+'/benzinga_earnings_full.parquet',columns=['ticker','date','time','date_status','last_updated']);pq.write_table(t,D+'/benzinga_earnings_schedule.parquet');print('earnings_schedule',t.num_rows)
g=pq.read_table(D+'/benzinga_guidance_full.parquet',columns=['benzinga_id','ticker','date','time','fiscal_period','fiscal_year','release_type','positioning','importance','currency','company_name','last_updated']);pq.write_table(g,D+'/benzinga_guidance_schedule.parquet');print('guidance_schedule',g.num_rows)
import pyarrow as pa,pyarrow.compute as pc
n=pq.read_table(D+'/benzinga_news_ticker_ts.parquet');n=n.append_column('published_ts',pc.cast(n['published_at'],pa.timestamp('ms',tz='UTC')))   # thread-tradedesk-23: replay view.dataset needs a tz-aware avail_col
pq.write_table(n,D+'/benzinga_news_ticker_ts_v2.parquet.part');os.replace(D+'/benzinga_news_ticker_ts_v2.parquet.part',D+'/benzinga_news_ticker_ts_v2.parquet');print('news_ticker_ts_v2',n.num_rows)
import subprocess,sys;subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','benzinga_estimates_pit.py')],check=False)   # 11-23: was manual since 11-18 (watchdog STALE 5d); derives from benzinga_earnings_full
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','benzinga_first_seen.py')],check=False)   # 12-06 massive: first_seen_utc + actual_avail_at on earnings_full (quantum-lab ask; gates actual_*)
# 12-07 massive: cik_ticker_monthend_pit moved to its own monthly CronJob (jobs.tsv cik_ticker_monthend; OOM-killed registry-regen at 3Gi and 8Gi in monthend_fill.fill)  subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','cik_ticker_monthend_pit.py')],check=False)   # 12-06 massive: PIT cik->ticker (navigator d2d5aa61)
