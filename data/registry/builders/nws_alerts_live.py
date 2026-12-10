#!/usr/bin/env python3
"""nws_alerts_live_v1 (thread-tradedesk-13): live NWS warnings with our own receipt time, polled every minute from api.weather.gov/alerts/active.
One row per (alert id, VTEC string, UGC) first seen: alert_id, sent (NWS issue time, UTC), received_at (our poll time, UTC), message_type, event,
vtec, action (NEW/CON/EXT/EXA/EXB/UPG/CAN/EXP/COR/ROU), office, phenomena, significance, etn, vtec_begin, vtec_end, ugc, state (= ugc[:2]).
Kept: significance W and phenomena in PH below. lag = received_at - sent. Writes refdata/nws_alerts_live_v1/YYYY-MM-DD.parquet (UTC day of received_at).
Seen keys in .cache/nws_alerts_live_seen.json (pruned after 14 days). Run every minute under flock; last line 'NWSLIVE OK|FAIL ...'."""
import os, re, sys, json, time, requests, pandas as pd

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'; OD = ROOT + 'data/refdata/nws_alerts_live_v1/'; SEEN = ROOT + '.cache/nws_alerts_live_seen.json'
PH = {'FW', 'FL', 'FF', 'FA', 'WS', 'BZ', 'IS', 'EC', 'WC', 'HZ', 'FZ', 'HU', 'TR', 'SS'}
V = re.compile(r'/([OTEX])\.([A-Z]{3})\.([A-Z]{4})\.([A-Z]{2})\.([A-Z])\.(\d{4})\.(\d{6}T\d{4}Z)-(\d{6}T\d{4}Z)/')


def vt(s):
    if s.startswith('000000'): return pd.NaT
    return pd.to_datetime(s, format='%y%m%dT%H%MZ', utc=True)


now = pd.Timestamp.now(tz='UTC')
try:
    r = requests.get('https://api.weather.gov/alerts/active', params={'status': 'actual'}, timeout=40,
                     headers={'User-Agent': '(ben@sack.io research)', 'Accept': 'application/geo+json'})
    r.raise_for_status(); F = r.json()['features']
    now = pd.Timestamp.now(tz='UTC')   # received_at = after the response, not before the poll (quantum-reviewer f0f2e54: the minute ceiling covered a pre-poll stamp only with minute-start cron + 40 s timeout)
except Exception as e:
    print('NWSLIVE FAIL', repr(e)[:200]); sys.exit(1)
seen = json.load(open(SEEN)) if os.path.exists(SEEN) else {}
rows = []
for f in F:
    p = f['properties']
    for v in (p.get('parameters') or {}).get('VTEC') or []:
        m = V.search(v)
        if not m or m.group(5) != 'W' or m.group(4) not in PH: continue
        for u in (p.get('geocode') or {}).get('UGC') or []:
            k = '|'.join((p['id'], v, u))
            if k in seen: continue
            seen[k] = now.isoformat()
            rows.append({'alert_id': p['id'], 'sent': pd.to_datetime(p.get('sent'), utc=True), 'received_at': now, 'message_type': p.get('messageType'),
                         'event': p.get('event'), 'vtec': v, 'action': m.group(2), 'office': m.group(3), 'phenomena': m.group(4), 'significance': m.group(5),
                         'etn': int(m.group(6)), 'vtec_begin': vt(m.group(7)), 'vtec_end': vt(m.group(8)), 'ugc': u, 'state': u[:2]})
first = not os.path.exists(SEEN)
if rows:
    os.makedirs(OD, exist_ok=True); o = OD + now.strftime('%Y-%m-%d') + '.parquet'
    n = pd.DataFrame(rows); n['backfill'] = first  # rows already active on the very first poll: received_at is NOT a receipt time
    if os.path.exists(o): n = pd.concat([pd.read_parquet(o), n], ignore_index=True)
    n.to_parquet(o + '.part', index=False); os.replace(o + '.part', o)
cut = (now - pd.Timedelta(days=14)).isoformat(); seen = {k: t for k, t in seen.items() if t >= cut}
json.dump(seen, open(SEEN + '.part', 'w')); os.replace(SEEN + '.part', SEEN)
hb = {'last_ok_poll_utc': now.isoformat(), 'features': len(F), 'new_rows': len(rows)}  # thread-tradedesk-13: quiet feed vs dead poller
json.dump(hb, open(OD + '_heartbeat.json.part', 'w')); os.replace(OD + '_heartbeat.json.part', OD + '_heartbeat.json')
print('NWSLIVE OK features', len(F), 'new', len(rows), 'seen', len(seen))
