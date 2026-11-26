#!/usr/bin/env python3
"""capture_freshness: alert the same day when a capture lane's expected file is missing 2h after its producer runs (quantum-navigator
11-26 191f6ef6 + ea490b6a, after hyperliquid_wallet_positions stopped at 11-24 08:04 and nothing alerted for ~48h). Hourly CronJob;
one stat or one directory listing per lane (one level, no walk). Three lane kinds:
  daily_file   dir of files named with the capture date; today's (ET date) file must exist by `deadline` ET
  daily_mtime  single file rewritten daily at `start` ET; after `deadline` ET its mtime must be >= today's start
  session      single file / dir rewritten per XNYS session D: for the latest session D with D 00:00 ET + deadline_h <= now,
               the newest mtime must be >= D 00:00 ET + start_h
DMs massive only when the set of late lanes changes (state in .cache/capture_freshness.json). Last line starts 'capture_freshness'."""
import os, json, time, datetime as dt, urllib.request
from zoneinfo import ZoneInfo
ET = ZoneInfo('America/New_York')
R = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', '..'))
F = R + '/data/refdata/'; SF = R + '/.cache/capture_freshness.json'
CAL = '/mnt/nas/data/quantum/refdata/calendar/us_equity_sessions.json'
HL = 'massive-hyperliquid-snapshots 07:05 ET'
LANES = [  # name, path, kind, start, deadline (daily: 'HH:MM' ET; session: hours after D 00:00 ET), producer
    ('hyperliquid_leaderboard', F + 'hyperliquid_leaderboard/', 'daily_file', None, '09:05', HL),
    ('hyperliquid_vaults', F + 'hyperliquid_vaults/', 'daily_file', None, '09:05', HL),
    ('hyperliquid_vault_details', F + 'hyperliquid_vault_details/', 'daily_file', None, '09:05', HL),
    ('hyperliquid_wallet_positions', F + 'hyperliquid_wallet_positions/', 'daily_file', None, '09:05', HL),
    ('hyperliquid_wallet_fills', F + 'hyperliquid_wallet_fills/', 'daily_file', None, '09:05', HL),
    ('cik_ticker_snapshots', F + 'cik_ticker_snapshots/', 'daily_file', None, '09:00', 'massive-cik-ticker-map 07:00 ET'),
    ('ticker_reference_us', F + 'ticker_reference_us.parquet', 'daily_mtime', '07:00', '09:00', 'registry-regen 07:00 ET (ticker_reference_daily.py)'),
    ('ticker_ref_snapshots', F + 'ticker_ref_snapshots/', 'session', 18.0, 20.25, 'massive-loop ref_snapshots 18:15 ET Mon-Fri'),
    ('alfred_baa_aaa_asof', F + 'alfred_baa_aaa_asof/', 'daily_file', None, '09:30', 'massive-loop 07:30 ET'),
    ('google_trends_pit', F + 'google_trends_pit.parquet', 'daily_mtime', '20:00', '22:00', 'massive-google-trends-pit 20:00 ET'),
    ('stock_day_aggs_unadj', F + 'stock_day_aggs_unadj.parquet', 'session', 16.5, 19.25, 'refdata unadj append 17:10 ET'),
    ('stock_day_aggs_adj', F + 'stock_day_aggs_adj.parquet', 'session', 16.75, 19.75, 'server5 host cron 17:25 ET'),
    ('stock_day_aggs_adj_v2', F + 'stock_day_aggs_adj_v2.parquet', 'session', 16.75, 19.75, 'server5 host cron 17:25 ET'),
    ('option_greeks_iv', '/mnt/overflow/massive/option_greeks_iv/{Y}/', 'session', 30.0, 32.6, 'option-greeks-iv D+1 06:30 ET'),
]


def newest(p):
    if not p.endswith('/'):
        return os.path.getmtime(p)
    y = time.localtime().tm_year
    ds = [p.replace('{Y}', str(x)) for x in (y, y - 1)] if '{Y}' in p else [p]
    m = [e.stat().st_mtime for d in ds if os.path.isdir(d) for e in os.scandir(d) if e.is_file() and not e.name.startswith('.')]
    return max(m) if m else None


def at(day, hhmm):
    h, m = map(int, hhmm.split(':')); return dt.datetime.combine(day, dt.time(h, m), ET)


now = dt.datetime.now(ET); today = now.date()
sess = [dt.date.fromisoformat(s) for s in json.load(open(CAL))['sessions'] if s <= today.isoformat()][-10:]
res = {}; bad = {}
for name, p, kind, start, dl, prod in LANES:
    try:
        if kind == 'daily_file':
            if now < at(today, dl):
                res[name] = f'ok (deadline {dl} ET not reached)'; continue
            names = os.listdir(p); ok = any(today.isoformat() in n for n in names)
            why = f"no {today} file by {dl} ET (producer {prod}); newest {max(names) if names else 'none'}"
        elif kind == 'daily_mtime':
            ref = at(today, start) if now >= at(today, dl) else at(today - dt.timedelta(days=1), start)
            nm = os.path.getmtime(p); ok = nm >= ref.timestamp()
            why = f"mtime {dt.datetime.fromtimestamp(nm, ET):%m-%d %H:%M} < {ref:%m-%d %H:%M} ET (producer {prod})"
        else:
            due = [d for d in sess if dt.datetime.combine(d, dt.time(0), ET) + dt.timedelta(hours=dl) <= now]
            d = due[-1]; ref = dt.datetime.combine(d, dt.time(0), ET) + dt.timedelta(hours=start)
            nm = newest(p); ok = nm is not None and nm >= ref.timestamp()
            why = f"session {d}: newest write {dt.datetime.fromtimestamp(nm, ET):%m-%d %H:%M} if any < {ref:%m-%d %H:%M} ET (producer {prod})" if nm else f'session {d}: no file'
    except OSError as x:
        ok, why = False, f'unreadable: {x}'
    res[name] = 'ok' if ok else 'LATE ' + why
    if not ok:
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
st['last_run'] = now.isoformat(timespec='minutes'); st['lanes'] = res
os.makedirs(os.path.dirname(SF), exist_ok=True); tmp = SF + '.tmp'; json.dump(st, open(tmp, 'w'), indent=1); os.replace(tmp, SF)
for k, v in res.items():
    print(f'{k:30s} {v}')
print('capture_freshness', len(LANES), 'lanes', len(bad), 'late', sorted(bad))
