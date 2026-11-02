"""FOMC meetings 2004-2020 from federalreserve.gov/monetarypolicy/fomchistorical{YYYY}.htm -> refdata/fomc_meetings_history.parquet.
Same columns as econ_calendar (date = decision day = last day of the meeting) + scheduled, meeting_type, meeting_days.
scheduled = header says 'Meeting' and not unscheduled/cancelled; conference calls and unscheduled meetings kept with scheduled=False.
time = statement release ET: 14:15 through 2012, 14:00 from 2013, 12:30 on the 2011-04..2012-12 press-conference meetings.
One-off (history is static); rerun to rebuild.
"""
import re, html, time, urllib.request, pandas as pd

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/fomc_meetings_history.parquet'
PC1230 = {'2011-04-27', '2011-06-22', '2011-11-02', '2012-01-25', '2012-04-25', '2012-06-20', '2012-09-13', '2012-12-12'}
MON = {m: i for i, m in enumerate(['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], 1)}
rows = []
for y in range(2004, 2021):
    url = f'https://www.federalreserve.gov/monetarypolicy/fomchistorical{y}.htm'
    for k in range(4):
        try:
            t = urllib.request.urlopen(urllib.request.Request(url, headers={'User-Agent': 'curl/7.81.0'}), timeout=60).read().decode('utf-8', 'replace'); break
        except Exception:
            time.sleep(5)
    else:
        raise SystemExit(f'fetch failed {url}')
    for m in re.finditer(r'<h5[^>]*>(.*?)</h5>', t, re.S):
        h = re.sub(r'<[^>]+>|\s+', ' ', html.unescape(m.group(1))).strip()
        g = re.match(r'([A-Za-z]+)(?:/([A-Za-z]+))?\s+(\d+)(?:\s*-\s*(?:([A-Za-z]+)\s+)?(\d+))?\s+(.*?)\s+-\s+(\d{4})$', h)
        if not g:
            print('skip', h); continue
        m1, m1b, d1, m2, d2, kind, yy = g.groups()  # 'April/May 30-1' -> end month May
        end = pd.Timestamp(int(yy), MON[(m2 or m1b or m1)[:3]], int(d2 or d1))
        sched = 'Meeting' in kind and not re.search('unscheduled|cancelled', kind, re.I)
        ds = end.strftime('%Y-%m-%d')
        tm = '12:30' if ds in PC1230 else ('14:15' if y <= 2012 else '14:00')
        rows.append(dict(date=end, time=tm if sched else None, agency='Federal Reserve', release='FOMC meeting',
                         referencePeriod=None, highImpact=True, sourceUrl=url, scheduled=sched, meeting_type=kind,
                         meeting_days=1 if d2 is None else 2, header=h))
d = pd.DataFrame(rows).drop_duplicates('header').sort_values('date').reset_index(drop=True)
d['event_at'] = pd.to_datetime(d.date.dt.strftime('%Y-%m-%d ') + d.time.fillna('23:59')).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
d = d[['date', 'time', 'event_at', 'agency', 'release', 'referencePeriod', 'highImpact', 'sourceUrl', 'scheduled', 'meeting_type', 'meeting_days', 'header']]
d.to_parquet(OUT + '.part', index=False)
import os; os.replace(OUT + '.part', OUT)
print('fomc', len(d), 'scheduled', int(d.scheduled.sum()), d.groupby(d.date.dt.year).scheduled.sum().to_dict(), d.meeting_type.value_counts().to_dict())
