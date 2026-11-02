#!/usr/bin/env python3
"""earnings_calendar_pit_v1: append-only PIT earnings calendar (thread-tradedesk-111) -> data/refdata/earnings_calendar_pit_v1.parquet.
Each run pulls live Benzinga earnings (REST /benzinga/v1/earnings, date today..today+21d) and appends every
(ticker, report_date, session, time, date_status) not seen before, with available_at = UTC capture instant (first visible to us).
session from time: 00:00:00 -> unknown, <09:30 bmo, >=16:00 amc, else dmh.
Seeded once from earnings_schedule_snapshots (available_at = snapshot_at, seed=True; history starts 2026-10-21).
Cron weekdays 06:45/09:15/12:15/15:15 ET on server5.  usage: earnings_calendar_pit.py
"""
import os, sys, requests, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import _atomic  # noqa: F401  atomic .parquet writes

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'; R = ROOT + 'data/refdata/'
OUT = R + 'earnings_calendar_pit_v1.parquet'
KEY = [l.split('=', 1)[1].strip().strip('"\'') for l in open(ROOT + '.env') if l.split('=', 1)[0] in ('MASSIVE_API_KEY', 'POLYGON_API_KEY')][0]
K = ['ticker', 'report_date', 'session', 'time', 'date_status']


def session(t):
    t = (t or '00:00:00')[:8]
    return 'unknown' if t == '00:00:00' else 'bmo' if t < '09:30:00' else 'amc' if t >= '16:00:00' else 'dmh'


def norm(d):
    d = d.rename(columns={'date': 'report_date'}).copy()
    d['time'] = d.time.fillna('00:00:00').astype(str).str[:8]
    d['session'] = d.time.map(session)
    d['date_status'] = d.date_status.fillna('unknown').astype(str)
    d['last_updated'] = pd.to_datetime(d.last_updated, utc=True, errors='coerce', format='ISO8601')
    return d


def pull(now):
    t = now.tz_convert('America/New_York').normalize()
    url, p, rows = 'https://api.massive.com/benzinga/v1/earnings', {
        'date.gte': f'{t:%Y-%m-%d}', 'date.lte': f'{t + pd.Timedelta(days=21):%Y-%m-%d}', 'limit': 1000, 'sort': 'date.asc'}, []
    S = requests.Session(); S.headers['Authorization'] = 'Bearer ' + KEY
    while url:
        r = S.get(url, params=p, timeout=60); r.raise_for_status(); j = r.json()
        rows += [{k: x.get(k) for k in ('ticker', 'date', 'time', 'date_status', 'last_updated')} for x in j.get('results', [])]
        url, p = j.get('next_url'), None
    if len(rows) < 50: raise RuntimeError('earnings pull too short %d' % len(rows))
    return norm(pd.DataFrame(rows))


def seed():
    s = norm(pd.read_parquet(R + 'earnings_schedule_snapshots.parquet'))
    s = s.sort_values('snapshot_at').drop_duplicates(K, keep='first')
    return s.assign(available_at=s.snapshot_at, seed=True)[K + ['last_updated', 'available_at', 'seed']]


def main():
    now = pd.Timestamp.now(tz='UTC').floor('s')
    old = pd.read_parquet(OUT) if os.path.exists(OUT) else seed()
    new = pull(now).dropna(subset=['ticker', 'report_date']).drop_duplicates(K)
    seen = pd.MultiIndex.from_frame(old[K])
    add = new[~pd.MultiIndex.from_frame(new[K]).isin(seen)].assign(available_at=now, seed=False)[K + ['last_updated', 'available_at', 'seed']]
    d = pd.concat([old, add], ignore_index=True).sort_values(['available_at', 'ticker'])
    d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
    print('calendar_pit', now, 'pulled', len(new), 'added', len(add), 'total', len(d), flush=True)


main()
