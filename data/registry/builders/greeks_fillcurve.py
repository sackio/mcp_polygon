#!/usr/bin/env python3
"""greeks_fillcurve: measure when Massive fills NULL quotes/greeks in /options/v1/analytics after session D, so option_greeks_iv's re-fetch
times can be set from data (quantum-navigator 11-26 aa4267ac + 7be1b9c9, quantum-reviewer 9f3975a0). One pass per run (CronJob every 2h):
for each date not yet done, re-fetch D into /mnt/overflow/massive/ogi_fill/<D>/<MMDD_HHMM>/ and compare it with the 06:30 capture (v1) and
the previous fetch. Counts NULL->value fills and revisions of populated values. A date is done when it has gained fills vs v1 and then shows
two unchanged fetches (no fills, no revisions), or after D+4. State and the per-fetch history are kept in ogi_fill/state.json; massive is DMed
once when every date is done. Usage: greeks_fillcurve.py 2026-11-24 2026-11-25 (last line starts 'greeks_fillcurve')."""
import os, sys, json, shutil, subprocess, datetime as dt, urllib.request
import pandas as pd
from zoneinfo import ZoneInfo
ET = ZoneInfo('America/New_York'); W = '/mnt/overflow/massive/ogi_fill/'; SF = W + 'state.json'
REPO = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', '..')
V1 = '/mnt/overflow/massive/option_greeks_iv'
C = ['ticker', 'implied_volatility', 'option_price', 'open_interest', 'volume', 'risk_free_rate']


def rd(p, d):
    return pd.read_parquet(f'{p}/{d[:4]}/{d}.parquet', columns=C)


def diff(a, b):
    m = a.merge(b, on='ticker', suffixes=('_a', '_b'))
    o = {k + '_fill': int((m[k + '_a'].isna() & m[k + '_b'].notna()).sum()) for k in C[1:]}
    o |= {k + '_rev': int((m[k + '_a'].notna() & m[k + '_b'].notna() & (m[k + '_a'] != m[k + '_b'])).sum()) for k in C[1:]}
    o['to_null'] = int((m.implied_volatility_a.notna() & m.implied_volatility_b.isna()).sum())
    return o


os.makedirs(W, exist_ok=True)
st = json.load(open(SF)) if os.path.exists(SF) else {}
for d in sys.argv[1:]:
    st.setdefault(d, {'prev': None, 'first_fill': None, 'quiet': 0, 'done': None, 'history': []})
now = dt.datetime.now(ET)
for d in sys.argv[1:]:
    v = st[d]
    if v['done']:
        continue
    if now.date() > dt.date.fromisoformat(d) + dt.timedelta(days=4):
        v['done'] = 'cap D+4'; print('greeks_fillcurve', d, 'DONE cap D+4 first_fill', v['first_fill'], flush=True); continue
    out = f'{W}{d}/{now:%m%d_%H%M}/'; os.makedirs(out, exist_ok=True)
    r = subprocess.run([sys.executable, 'data/registry/builders/option_greeks_iv.py', '--from', d, '--to', d], cwd=REPO,
                       env=dict(os.environ, OGI_OUT=out), capture_output=True, text=True, timeout=1500)
    try:
        c = rd(out, d)
    except Exception as x:
        print('greeks_fillcurve', d, 'fetch failed', r.stdout[-300:], r.stderr[-300:], x, flush=True); shutil.rmtree(out, True); continue
    v1 = diff(rd(V1, d), c)
    fp = diff(rd(v['prev'], d), c) if v['prev'] and os.path.exists(v['prev']) else None
    if v['first_fill'] is None and v1['implied_volatility_fill'] + v1['option_price_fill'] > 0:
        v['first_fill'] = now.isoformat(timespec='minutes')
    ch = None if fp is None else sum(fp.values())
    v['quiet'] = v['quiet'] + 1 if (ch == 0 and v['first_fill']) else 0
    h = {'at': now.isoformat(timespec='minutes'), 'rows': len(c), 'iv_null': int(c.implied_volatility.isna().sum()), 'vs_0630': v1, 'vs_prev': fp}
    v['history'].append(h)
    print('greeks_fillcurve', d, json.dumps(h), 'first_fill', v['first_fill'], 'quiet', v['quiet'], flush=True)
    if v['prev'] and os.path.exists(v['prev']):
        shutil.rmtree(v['prev'], True)
    v['prev'] = out
    if v['quiet'] >= 2:
        v['done'] = 'settled'; print('greeks_fillcurve', d, 'DONE settled first_fill', v['first_fill'], flush=True)
done = all(st[d]['done'] for d in sys.argv[1:])
if done and not st.get('_notified'):
    msg = 'greeks_fillcurve done: ' + json.dumps({d: {'done': st[d]['done'], 'first_fill': st[d]['first_fill']} for d in sys.argv[1:]}) + \
          '. Per-fetch history in /mnt/overflow/massive/ogi_fill/state.json. Suspend CronJob massive-greeks-fillcurve.'
    urllib.request.urlopen(urllib.request.Request('http://192.168.1.168:3030/messages', json.dumps(
        {'to': ['massive'], 'from': 'massive-cron', 'subject': 'greeks fillcurve done', 'content': msg}).encode(), {'Content-Type': 'application/json'}), timeout=30)
    st['_notified'] = now.isoformat(timespec='minutes')
tmp = SF + '.tmp'; json.dump(st, open(tmp, 'w'), indent=1); os.replace(tmp, SF)
print('greeks_fillcurve', 'done' if done else 'pending', {d: st[d]['done'] or f"quiet={st[d]['quiet']}" for d in sys.argv[1:]}, flush=True)
