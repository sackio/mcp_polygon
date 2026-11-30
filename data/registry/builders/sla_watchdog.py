#!/usr/bin/env python3
"""sla_watchdog: page BEFORE a live book's trade time when an input it reads is stale (tradedesk real-money plan, item 12-01
'live-input SLA watchdog'; quantum-navigator 11-26). Every 15 min on XNYS sessions.
Live books = consumers/<book>.json that have an R0 receipt dir receipts_r0/<book>/ (certified), or SLA_CONSUMERS=a,b.
For each book run (consumer 'runs' = 'M[,M] H[,H] * * DOW ET') due within LOOKAHEAD_MIN, every 'lookup' dataset must hold the
previous XNYS session: max(range_col) from parquet row-group stats (no data read) >= the session before the run's date.
A stale/unreadable input sends ONE warning-priority DM to tradedesk + massive per (book, run, dataset); a recovery DM follows.
Simulation (SLA_NOW=<iso ET>) and --test page massive only, subject TEST. Test: --test <dataset> pretends a run is due in 30 min and the dataset must hold tomorrow's session; DMs massive only, subject TEST.
State .cache/sla_watchdog.json. Last line starts 'sla_watchdog'."""
import os, sys, json, glob, datetime as dt, urllib.request
from zoneinfo import ZoneInfo
import pyarrow.parquet as pq
ET = ZoneInfo('America/New_York')
REG = os.environ.get('SLA_REG') or os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
R = os.path.abspath(os.path.join(REG, '..', '..'))
SF = os.environ.get('SLA_STATE') or R + '/.cache/sla_watchdog.json'
CAL = '/mnt/nas/data/quantum/refdata/calendar/us_equity_sessions.json'
LOOKAHEAD_MIN = 90
TEST = sys.argv[2] if len(sys.argv) > 2 and sys.argv[1] == '--test' else None
SIM = bool(TEST or os.environ.get('SLA_NOW'))  # simulated clock or test: page massive only, never tradedesk


def dm(to, subject, content, prio='warning'):
    urllib.request.urlopen(urllib.request.Request('http://192.168.1.168:3030/messages', json.dumps(
        {'to': to, 'from': 'massive-cron', 'subject': subject, 'content': content, 'priority': prio}).encode(),
        {'Content-Type': 'application/json'}), timeout=30)


def runs_on(spec, day):  # 'M[,M] H[,H] * * DOW ET' -> datetimes on day
    f = str(spec).replace('ET', '').split()
    if len(f) < 5: return []   # 'stream' / 'unconfirmed' / 'suspended' (rl online learners, 11-30): no scheduled run to watch
    dow = f[4]; wd = (day.isoweekday() % 7)
    ok = dow == '*' or any((lambda a, b: a <= wd <= b)(*map(int, p.split('-'))) if '-' in p else int(p) == wd for p in dow.split(','))
    return [dt.datetime.combine(day, dt.time(int(h), int(m)), ET) for h in f[1].split(',') for m in f[0].split(',')] if ok else []


def data_max(e):
    p, col = e['path'], e.get('range_col') or 'date'
    files = [p] if p.endswith('.parquet') else sorted(glob.glob(p.rstrip('/') + '/**/*.parquet', recursive=True))[-3:]
    mx = None
    for fp in files:
        md = pq.ParquetFile(fp).metadata; i = md.schema.names.index(col)
        for g in range(md.num_row_groups):
            s = md.row_group(g).column(i).statistics
            if s is not None and s.has_min_max:
                v = s.max; v = v.date().isoformat() if hasattr(v, 'date') else str(v)[:10]
                mx = v if mx is None or v > mx else mx
    return mx


now = dt.datetime.fromisoformat(os.environ['SLA_NOW']).replace(tzinfo=ET) if os.environ.get('SLA_NOW') else dt.datetime.now(ET); today = now.date()
sess = json.load(open(CAL))['sessions']
cat = {e['name']: e for e in (lambda c: c.get('datasets', c) if isinstance(c, dict) else c)(json.load(open(REG + '/catalog.json')))
       if isinstance(e, dict) and 'name' in e}
want = os.environ.get('SLA_CONSUMERS')
books = want.split(',') if want else sorted(os.path.basename(d.rstrip('/')) for d in glob.glob(REG + '/receipts_r0/*/')
                                            if os.path.exists(f'{REG}/consumers/{os.path.basename(d.rstrip("/"))}.json'))
st = json.load(open(SF)) if os.path.exists(SF) and not TEST else {}
paged = st.get('paged', {}); out = []; checked = 0
if TEST or today.isoformat() in sess:
    for b in books:
        c = json.load(open(f'{REG}/consumers/{b}.json'))
        rs = [now + dt.timedelta(minutes=30)] if TEST else [r for r in runs_on(c['runs'], today) if now - dt.timedelta(minutes=15) <= r <= now + dt.timedelta(minutes=LOOKAHEAD_MIN)]
        for r in rs:
            need = (today + dt.timedelta(days=1)).isoformat() if TEST else max(s for s in sess if s < r.date().isoformat())
            for ds in ([TEST] if TEST else c.get('lookup', [])):
                n = ds.split('/', 1)[-1]; key = f'{b}|{r:%Y-%m-%dT%H:%M}|{n}'; checked += 1
                try:
                    mx = data_max(cat[n]); ok = mx is not None and mx >= need
                    why = f'{n} holds through {mx}, needs {need}'
                except Exception as x:
                    ok, why = False, f'{n} unreadable: {type(x).__name__} {x}'[:300]
                out.append(f"{b} run {r:%H:%M} {'ok' if ok else 'STALE'} {why}")
                if not ok and key not in paged:
                    msg = (f'SLA PAGE: book {b} (owner {c.get("owner")}) runs {r:%m-%d %H:%M} ET and its input is stale: {why}. '
                           f'Path {cat.get(n, {}).get("path")}. massive is on it; book owner decide whether to skip this run.')
                    try:
                        dm(['massive'] if SIM else ['tradedesk', 'massive'], ('TEST ' if SIM else '') + 'SLA page: stale live input', msg)
                        paged[key] = {'why': why, 'at': now.isoformat(timespec='minutes')}
                    except Exception as x:
                        out.append(f'page DM failed {x}')
                elif ok and key in paged and not paged[key].get('recovered'):
                    try:
                        dm(['massive'] if SIM else ['tradedesk', 'massive'], 'SLA recovered', f'SLA RECOVERED: book {b} run {r:%m-%d %H:%M} ET: {why}.', 'info')
                        paged[key]['recovered'] = now.isoformat(timespec='minutes')
                    except Exception as x:
                        out.append(f'recovery DM failed {x}')
if not TEST:
    cut = (today - dt.timedelta(days=7)).isoformat()
    st = {'paged': {k: v for k, v in paged.items() if k.split('|')[1] >= cut}, 'last_run': now.isoformat(timespec='minutes'), 'last': out}
    os.makedirs(os.path.dirname(SF), exist_ok=True); tmp = SF + '.tmp'; json.dump(st, open(tmp, 'w'), indent=1); os.replace(tmp, SF)
print('\n'.join(out))
print('sla_watchdog', 'TEST' if TEST else '', 'books', books, 'checks', checked, 'stale', sum('STALE' in o for o in out))
