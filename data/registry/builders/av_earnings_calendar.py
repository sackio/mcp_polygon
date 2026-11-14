#!/usr/bin/env python3
"""Daily Alpha Vantage EARNINGS_CALENDAR (whole market, horizon 3month) -> .cache/alphavantage/earnings_calendar.json (latest, overwritten)
and .cache/alphavantage/snapshots/<UTC date>.json (permanent PIT archive, NEVER overwritten). Replaces the LLM-run broker job
earnings-calendar-cache-refresh (2026-10-23). Calls the REST API directly with ALPHAVANTAGE_API_KEY from this repo's .env (the MCP's
preview truncation does not apply to REST). Refuses to write if columns change or fewer than 200 rows (a relative guard refused the natural post-season shrink, 11-06..11-13); exits 1 so cron mail/log shows it."""
import re,csv,io,json,os,sys,datetime as dt,requests
R='/mnt/nas/data/code/forks/mcp_polygon/';D=R+'.cache/alphavantage/'
k=re.search(r'^ALPHAVANTAGE_API_KEY=(\S+)',open(R+'.env').read(),re.M).group(1)
rows=list(csv.DictReader(io.StringIO(requests.get('https://www.alphavantage.co/query',params=dict(function='EARNINGS_CALENDAR',horizon='3month',apikey=k),timeout=120).text)))
old=json.load(open(D+'earnings_calendar.json'))['rows']
if not rows or set(rows[0])!=set(old[0]) or len(rows)<200:   # was <80% of previous: refused 11-06..11-13 as the post-season 3-month horizon shrank naturally (2580->846), losing 9 snapshots
    print('REFUSED rows',len(rows),'prev',len(old),'cols',list(rows[0]) if rows else None);sys.exit(1)
now=dt.datetime.now(dt.timezone.utc);p={'fetched_at':now.isoformat().replace('+00:00','Z'),'horizon':'3month','rows':rows}
json.dump(p,open(D+'earnings_calendar.json.part','w'));os.replace(D+'earnings_calendar.json.part',D+'earnings_calendar.json')
snap=D+'snapshots/'+now.strftime('%Y-%m-%d')+'.json'
if not os.path.exists(snap): json.dump(p,open(snap+'.part','w'));os.replace(snap+'.part',snap)
print('earnings_calendar rows',len(rows),'prev',len(old),'snapshot',os.path.basename(snap))
