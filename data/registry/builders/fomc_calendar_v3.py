"""fomc_calendar_v3: fomc_calendar_2003_2026_v2 (frozen history, tape-corrected statement times) + every scheduled meeting the Fed lists on
federalreserve.gov/monetarypolicy/fomccalendars.htm that v2 lacks: past ones get the decision parsed from the statement press release
(monetaryYYYYMMDDa.htm), future ones are status='upcoming' with NULL targets/decision. New column status: 'held' | 'upcoming'.
thread-tradedesk-109 11-14: v2 had no scheduled date after 2026-09-16 (Oct 28 and Dec 9 2026 and all of 2027 missing).
Weekly refresh (massive-loop); rows from v2 are never changed. Out refdata/fomc_calendar_v3.parquet."""
import re, html, urllib.request, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'; OUT = R + 'fomc_calendar_v3.parquet'
MON = {m: i for i, m in enumerate(['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'], 1)}
UA = {'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36'}
def get(u): return urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=60).read().decode('utf-8', 'replace')
def frac(x):
    x = x.strip(); w, _, f = x.partition('-')
    return float(w) + (eval(f) if f else 0)   # '3-3/4' -> 3.75
v2 = pd.read_parquet(R + 'fomc_calendar_2003_2026_v2.parquet'); v2['status'] = 'held'
have = set(v2.decision_date.astype(str)); note = v2.note.iloc[-1]
s = get('https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm'); rows = []
today = pd.Timestamp.now(tz='America/New_York').date()
for m in re.finditer(r'<h4><a id="\d+">(\d{4}) FOMC Meetings</a></h4>(.*?)(?=<h4><a id=|$)', s, re.S):
    y = int(m.group(1))
    for mo, dd in re.findall(r'fomc-meeting__month[^>]*><strong>([^<]+)</strong>.*?fomc-meeting__date[^>]*>([^<]+)<', m.group(2), re.S):
        mo, dd = mo.strip(), html.unescape(dd).strip(); last = re.findall(r'\d+', dd)[-1]
        mon = {k[:3]: v for k, v in MON.items()}[mo.split('/')[-1].strip()[:3]]   # 'April/May 30-1' -> the decision day is in the later month
        d = pd.Timestamp(y, mon, int(last)).date()
        if str(d) in have or d.year < 2026: continue
        r = dict(decision_date=str(d), kind='scheduled', heading=f'{y} {mo} {dd}', statement_time_et='14:00', statement_time_et_conv='14:00', note=note, time_source='convention (not tape-checked)')
        if d < today:
            t = html.unescape(re.sub('<[^>]+>', ' ', get(f'https://www.federalreserve.gov/newsevents/pressreleases/monetary{d:%Y%m%d}a.htm')))
            g = re.search(r'(maintain|raise|lower)\s+the target range for the federal funds rate\s+(?:by\s+[\d\-/]+\s+percentage points?\s+)?(?:to|at)\s+([\d\-/]+)\s+to\s+([\d\-/]+)\s+percent', t)
            lo, hi = frac(g.group(2)), frac(g.group(3)); prev = v2.sort_values('decision_date').iloc[-1] if not rows else pd.Series(rows[-1])
            r.update(target_lower_before=prev.target_lower_after, target_upper_before=prev.target_upper_after, target_lower_after=lo, target_upper_after=hi,
                     change_pp=round(hi - prev.target_upper_after, 2), decision={'maintain': 'hold', 'raise': 'hike', 'lower': 'cut'}[g.group(1)], status='held')
        else: r['status'] = 'upcoming'
        rows.append(r)
o = pd.concat([v2, pd.DataFrame(rows)], ignore_index=True).sort_values('decision_date').reset_index(drop=True)
o.to_parquet(OUT + '.part', index=False); import os; os.replace(OUT + '.part', OUT)
print('fomc_calendar_v3', len(o), 'rows; added', [(r['decision_date'], r['status'], r.get('decision')) for r in rows])
