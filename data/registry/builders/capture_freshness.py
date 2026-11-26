#!/usr/bin/env python3
"""capture_freshness: alert when a capture lane's newest file is older than 2x its cadence (quantum-navigator 11-26 191f6ef6, after
hyperliquid_wallet_positions stopped at 11-24 08:04 and nothing alerted for ~48h). Hourly CronJob; one stat per lane (one level, no walk).
utc lanes: write expected every 24h -> breach when the newest mtime is older than 48h.
nyse lanes: write expected per XNYS session D at D 00:00 ET + due_h -> breach when 2 or more sessions came due after the newest mtime.
DMs massive only when the breached set changes (state in .cache/capture_freshness.json). Last line starts 'capture_freshness'."""
import os, json, time, datetime as dt, urllib.request
from zoneinfo import ZoneInfo
ET = ZoneInfo('America/New_York')
R = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', '..'))
F = R + '/data/refdata/'; SF = R + '/.cache/capture_freshness.json'
CAL = '/mnt/nas/data/quantum/refdata/calendar/us_equity_sessions.json'
LANES = [  # name, path (file, or dir = newest entry one level down; {Y} = current year), kind, due_h (nyse: hours after session-date 00:00 ET)
    ('hyperliquid_leaderboard', F + 'hyperliquid_leaderboard/', 'utc', None),
    ('hyperliquid_vaults', F + 'hyperliquid_vaults/', 'utc', None),
    ('hyperliquid_vault_details', F + 'hyperliquid_vault_details/', 'utc', None),
    ('hyperliquid_wallet_positions', F + 'hyperliquid_wallet_positions/', 'utc', None),
    ('hyperliquid_wallet_fills', F + 'hyperliquid_wallet_fills/', 'utc', None),
    ('cik_ticker_snapshots', F + 'cik_ticker_snapshots/', 'utc', None),
    ('alfred_baa_aaa_asof', F + 'alfred_baa_aaa_asof/', 'utc', None),
    ('google_trends_pit', F + 'google_trends_pit.parquet', 'utc', None),
    ('stock_day_aggs_unadj', F + 'stock_day_aggs_unadj.parquet', 'nyse', 17.5),
    ('stock_day_aggs_adj', F + 'stock_day_aggs_adj.parquet', 'nyse', 17.75),
    ('stock_day_aggs_adj_v2', F + 'stock_day_aggs_adj_v2.parquet', 'nyse', 17.75),
    ('option_greeks_iv', '/mnt/overflow/massive/option_greeks_iv/{Y}/', 'nyse', 30.75),
]


def newest(p):
    if not p.endswith('/'):
        return os.path.getmtime(p)
    ys = [p.replace('{Y}', str(y)) for y in (time.localtime().tm_year, time.localtime().tm_year - 1)] if '{Y}' in p else [p]
    m = [e.stat().st_mtime for y in ys if os.path.isdir(y) for e in os.scandir(y) if e.is_file() and not e.name.startswith('.')]
    return max(m) if m else None


now = time.time(); nowd = dt.datetime.now(ET)
sess = [s for s in json.load(open(CAL))['sessions'] if s <= nowd.date().isoformat()][-15:]
res = {}; bad = {}
for name, p, kind, due in LANES:
    try:
        nm = newest(p)
    except OSError:
        nm = None
    if nm is None:
        res[name] = 'no file'; bad[name] = 'no file'; continue
    age_h = (now - nm) / 3600
    if kind == 'utc':
        late = age_h > 48; why = f'newest {age_h:.0f}h old (limit 48h)'
    else:
        dues = [dt.datetime.fromisoformat(s).replace(tzinfo=ET) + dt.timedelta(hours=due) for s in sess]
        missed = [d for d in dues if nm < d.timestamp() <= now]
        late = len(missed) >= 2; why = f'{len(missed)} sessions due since newest write {age_h:.0f}h ago'
    res[name] = ('LATE ' if late else 'ok ') + why
    if late:
        bad[name] = why
st = json.load(open(SF)) if os.path.exists(SF) else {}
if sorted(bad) != sorted(st.get('bad', {})):
    new = sorted(set(bad) - set(st.get('bad', {}))); gone = sorted(set(st.get('bad', {})) - set(bad))
    msg = 'capture_freshness: ' + ('LATE ' + '; '.join(f'{k}: {bad[k]}' for k in new) if new else '') + \
          (' RECOVERED ' + ', '.join(gone) if gone else '') + f'. Now late: {sorted(bad) or "none"}.'
    try:
        urllib.request.urlopen(urllib.request.Request('http://192.168.1.168:3030/messages', json.dumps(
            {'to': ['massive'], 'from': 'massive-cron', 'subject': 'capture freshness', 'content': msg}).encode(), {'Content-Type': 'application/json'}), timeout=30)
        st['bad'] = bad
    except Exception as x:
        print('capture_freshness DM failed', x)
st['last_run'] = nowd.isoformat(timespec='minutes'); st['lanes'] = res
os.makedirs(os.path.dirname(SF), exist_ok=True); tmp = SF + '.tmp'; json.dump(st, open(tmp, 'w'), indent=1); os.replace(tmp, SF)
for k, v in res.items():
    print(f'{k:32s} {v}')
print('capture_freshness', len(LANES), 'lanes', len(bad), 'late', sorted(bad))
