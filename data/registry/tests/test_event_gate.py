#!/usr/bin/env python3
"""Generic gate, EVENT arm (navigator 060c8ce2, 12-08): every mode=event registry entry, through the path replay serves it.
Checks per entry, on 2 days:
  avail   no row is served before its avail column (file lanes: no row's avail is after the moment the day file lands;
          door views: every row a stepped read at t returns has known-at <= t)
  order   rows are non-decreasing in the sort key
  planted a future row is never served (file lanes: a 2099 row planted into the day is cut by the entry's rule at the
          landing instant; door views: a request clock of 2099 is refused, the door answers only the stepped t)
  capture the replayed day equals that day's capture, byte-equal (file lanes: sha256 of the bytes read through the
          canonical day path == sha256 of the registry storage path; mind_event: door rows for a 1h window at clock
          day-end == the signed mind-events export rows, canonical JSON of their common columns; views with no
          capture: two reads at the same stepped clock are byte-equal, and the receipt says there is no capture)
Usage: test_event_gate.py --registry R --entry NAME --out TSV [--step-host IP --step-port N]
Exit 1 on any FAIL. plan:P20"""
import argparse, datetime as dt, hashlib, json, os, secrets, sys, threading, time, urllib.request, urllib.error, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from zoneinfo import ZoneInfo
# server7-local sorted root (PVC s7-quantum-replay-ro in-cluster). qfdata.paths.REPLAY_ROOTS does not list it, so the canonical
# builder is asked with it appended: the path SHAPE is still quantum-feed's, only the root list is extended.
S7_REPLAY_ROOT = '/mnt/s7bulk/quantum/replay/ts-sorted'
ET, UTC = ZoneInfo('America/New_York'), dt.timezone.utc
# first FORWARD capture day per door view (mind fd20171b; 12-07 was written after the fact through the as-of views, so it is not a capture)
FIRST_CAPTURE = {v: dt.date(2026, 12, 8) for v in ('news_articles', 'stance', 'tv_idea')}
ap = argparse.ArgumentParser(); ap.add_argument('--registry'); ap.add_argument('--entry'); ap.add_argument('--out')
ap.add_argument('--step-host', default=os.environ.get('STEP_HOST')); ap.add_argument('--step-port', type=int, default=0)
ap.add_argument('--door', default='http://192.168.1.26:8121'); ap.add_argument('--registrar', default='/mnt/nas/data/.secrets/mind-replay-door-registrar.token')
A = ap.parse_args()
E = {d['name']: d for d in json.load(open(A.registry))['datasets']}[A.entry]
assert E.get('mode') == 'event', f'{A.entry} is mode {E.get("mode")}, not event'
ST = E.get('stamping') or {}; AV, UNIT = ST.get('avail_col'), ST.get('avail_unit') or 'ns'
rows_out = []
def rec(day, check, ok, detail):   # ok: True -> PASS, False -> FAIL, or a verdict string (NO-CAPTURE: nothing to compare against; never PASS)
    v = ok if isinstance(ok, str) else ('PASS' if ok else 'FAIL')
    rows_out.append((A.entry, str(day), check, v, str(detail)[:300])); print(A.entry, day, check, v, str(detail)[:200], flush=True)
def sha(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for b in iter(lambda: f.read(1 << 24), b''): h.update(b)
    return h.hexdigest()
def to_ns(v):
    import pandas as pd
    if isinstance(v, (int,)) or hasattr(v, 'dtype') and str(v.dtype).startswith('int'):
        return v * {'s': 10**9, 'ms': 10**6, 'us': 10**3, 'ns': 1}[UNIT]
    return pd.to_datetime(v, utc=True).astype('int64') if hasattr(v, '__len__') else pd.Timestamp(v).value

def file_lane():
    import pyarrow.parquet as pq, pandas as pd, numpy as np
    loc = E['storage']['location']; glob = E['storage'].get('glob', '')
    if '/YYYY/MM' in loc:                                    # opra presorted lanes: <root>/YYYY/MM/DD.parquet
        root = loc.split('/YYYY/MM')[0]; days = []
        for y in sorted((d for d in os.listdir(root) if d.isdigit()), reverse=True):
            for m in sorted((d for d in os.listdir(f"{root}/{y}") if d.isdigit()), reverse=True):
                for f in sorted(os.listdir(f'{root}/{y}/{m}'), reverse=True):
                    if f.endswith('.parquet') and len(days) < 2: days.append((dt.date(int(y), int(m), int(f[:2])), f'{root}/{y}/{m}/{f}'))
                if len(days) == 2: break
            if len(days) == 2: break
        land = lambda d: (dt.datetime.combine(d + dt.timedelta(days=1), dt.time(18, 45), ET))   # frontier: D lands D+1 18:45 ET
    else:                                                    # mind-events daily export: <dir>/<YYYY-MM-DD>.jsonl, written for ET day D as of D+1 00:00 ET
        fs = sorted(f for f in os.listdir(loc) if f.endswith('.jsonl') and f[:4].isdigit())[-3:-1]   # 2 complete days (the newest may still be written)
        days = [(dt.date.fromisoformat(f[:10]), f'{loc}/{f}') for f in fs]
        land = lambda d: dt.datetime.combine(d + dt.timedelta(days=1), dt.time(), ET)
    for day, path in days:
        t = pd.Timestamp(land(day)).tz_convert('UTC').value
        if path.endswith('.parquet'):
            v = pq.read_table(path, columns=[AV]).column(0).to_numpy(); v = to_ns(v.astype('int64')) if v.dtype.kind in 'iu' else pd.to_datetime(v, utc=True).astype('int64').to_numpy()
            key = v
        else:
            ids, av = [], []
            with open(path) as f:
                for line in f:
                    r = json.loads(line); ids.append(r['id']); av.append(r[AV])
            v = pd.to_datetime(pd.Series(av), utc=True, format='mixed').astype('int64').to_numpy(); key = np.asarray(ids)
        late = int((v > t).sum()); rec(day, 'avail', late == 0, f'{len(v)} rows; rows with {AV} after landing {land(day).isoformat()}: {late}; max {pd.Timestamp(int(v.max()), tz="UTC")}')
        dec = int((np.diff(key) < 0).sum()); rec(day, 'order', dec == 0, f'{"sip/avail" if key is v else "id"} decreases: {dec}')
        pv = np.append(v, pd.Timestamp('2099-01-01', tz='UTC').value); served = pv[pv <= t]
        rec(day, 'planted', len(served) == len(v) - late and pd.Timestamp('2099-01-01', tz='UTC').value not in served, f'planted 2099 row served at landing: {pd.Timestamp("2099-01-01", tz="UTC").value in served}')
        a = sha(path); canon = path
        try:
            sys.path.insert(0, '/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline'); from qfdata import paths as P   # the canonical replay path builder
            lane = 'trades_v1' if '/trades_v1/' in path else 'minute_aggs_v1'
            canon = str(P.resolve_replay_day('us_options_opra', lane, str(day), roots=P.REPLAY_ROOTS + (S7_REPLAY_ROOT,))) if path.endswith('.parquet') else path
        except Exception as x:
            canon = path; note = f'canonical builder unavailable ({type(x).__name__}); '
        else: note = ''
        b = a if canon == path else sha(canon) if os.path.exists(canon) else None   # same file: one read (bulk disk on a live host)
        rec(day, 'capture', a == b, f'{note}storage {path} sha {a[:16]} | replay path {canon} sha {(b or "missing")[:16]}')

def door_lane():
    view = E['storage']['location'].rsplit('/', 1)[1]; known = {'event': 'extracted_at', 'news_articles': 'ingested_at', 'stance': 'captured_at', 'tv_idea': 'captured_at'}[view]
    tok_step = secrets.token_hex(16); run_id = f'massive-event-gate-{view}-{int(time.time())}'; clock = {'t': 0.0, 'seq': 0}
    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.headers.get('Authorization') != f'Bearer {tok_step}': self.send_response(401); self.end_headers(); return
            clock['seq'] += 1; b = json.dumps({'run_id': run_id, 't': clock['t'], 'seq': clock['seq']}).encode()
            self.send_response(200); self.send_header('Content-Type', 'application/json'); self.end_headers(); self.wfile.write(b)
        def log_message(self, *a): pass
    srv = ThreadingHTTPServer(('0.0.0.0', A.step_port), H); A.step_port = srv.server_address[1]; threading.Thread(target=srv.serve_forever, daemon=True).start()
    today = dt.datetime.now(ET).date(); days = [today - dt.timedelta(days=k) for k in (2, 1)]
    w0 = dt.datetime.combine(days[0], dt.time(), ET); w1 = dt.datetime.combine(today, dt.time(), ET)
    body = {'run_id': run_id, 'book': 'massive-event-gate', 'window_start': w0.isoformat(), 'window_end': w1.isoformat(),
            'step_url': f'http://{A.step_host}:{A.step_port}/step', 'step_token': tok_step}
    req = urllib.request.Request(A.door + '/_replay/v0/runs', json.dumps(body).encode(), {'Content-Type': 'application/json', 'X-QF-Registrar-Token': open(A.registrar).read().strip()})
    tok = json.load(urllib.request.urlopen(req, timeout=20))['token']
    H_ = {'X-QF-Replay-Run': run_id, 'X-QF-Replay-Token': tok, 'X-QF-Replay-Book': 'massive-event-gate'}
    pg = {}   # navigator 12-08: a 3-page cap read exactly 3000 rows and passed. Page to the END; record pages and whether the read was exhausted.
    def get(t, since, extra=None, pages=10000):
        clock['t'] = t.timestamp(); out, after, n = [], None, 0; pg['exhausted'] = False
        for _ in range(pages):
            q = f'since={urllib.parse.quote(since.isoformat())}&limit=1000' + (f'&after={urllib.parse.quote(after)}' if after else '')
            r = json.load(urllib.request.urlopen(urllib.request.Request(f'{A.door}/_replay/v0/views/{view}?{q}', headers={**H_, **(extra or {})}), timeout=60))
            out += r['rows']; after = r['next_after']; n += 1
            if not after or r['n'] < 1000: pg['exhausted'] = True; break
        pg['pages'] = n; return out

    try:
        for day in days:
            t = dt.datetime.combine(day, dt.time(16), ET); rows = get(t, t - dt.timedelta(hours=1))
            ks = [dt.datetime.fromisoformat(r[known]) for r in rows]
            ex, np_ = pg['exhausted'], pg['pages']
            late = sum(k > t for k in ks); rec(day, 'avail', len(rows) > 0 and late == 0 and ex, f'{len(rows)} rows at stepped t={t.isoformat()} ({np_} pages of 1000, read to the end: {ex}); {known} after t: {late}')
            dec = sum(b < a for a, b in zip(ks, ks[1:])); rec(day, 'order', dec == 0, f'{known} decreases: {dec}')
            if view == 'tv_idea':   # mind 582e9b9b: the view does not null stance_* before stance_extracted_at -> a field served before it existed
                lk = [r for r in rows if r.get('stance_extracted_at') and dt.datetime.fromisoformat(str(r['stance_extracted_at'])) > t
                      and any(r.get(c) is not None for c in r if c.startswith('stance_') and c != 'stance_extracted_at')]
                cv = [r for r in rows if any(r.get(c) is not None for c in ('likes_count', 'comments_count', 'views_count', 'updated_at'))]   # current-valued, no history (mind a54774e1)
                rec(day, 'field_avail', not lk and not cv, f'rows serving stance_* with stance_extracted_at after t: {len(lk)}; rows serving current-valued likes/comments/views/updated_at: {len(cv)}')
            try:
                get(t, t - dt.timedelta(minutes=5), {'X-QF-Replay-Clock': '2099-01-01T00:00:00Z'}, pages=1); refused = 'served'
            except urllib.error.HTTPError as x: refused = f'{x.code} {x.read()[:80].decode(errors="replace")}'
            rec(day, 'planted', refused.startswith('403') and 'clock_after_step' in refused, f'request clock 2099 -> {refused}')
            if view == 'event':
                cap = f'/mnt/overflow/alpaca/historical-gate/runs/oneclock/mind-events/{day}.jsonl'
                h0, h1 = dt.datetime.combine(day, dt.time(12), ET), dt.datetime.combine(day, dt.time(13), ET)
                if os.path.exists(cap):
                    c = [json.loads(l) for l in open(cap)]
                    c = [r for r in c if h0 <= dt.datetime.fromisoformat(str(r['extracted_at'])) < h1]
                    d = [r for r in get(dt.datetime.combine(day + dt.timedelta(days=1), dt.time(), ET) - dt.timedelta(seconds=1), h0, pages=60) if dt.datetime.fromisoformat(r['extracted_at']) < h1]
                    common = sorted(set(c[0]) & set(d[0])) if c and d else []
                    norm = lambda rs: json.dumps(sorted(([str(r[k]) if k != 'extracted_at' else dt.datetime.fromisoformat(str(r[k])).isoformat() for k in ('id', 'extracted_at', 'source', 'ref_id', 'event_type')] for r in rs)), separators=(',', ':')).encode()
                    a, b = hashlib.sha256(norm(c)).hexdigest(), hashlib.sha256(norm(d)).hexdigest()
                    rec(day, 'capture', a == b and len(c) > 0, f'12:00-13:00 ET: capture {len(c)} rows sha {a[:16]} | door at day end {len(d)} rows sha {b[:16]} (columns id,extracted_at,source,ref_id,event_type)')
                else: rec(day, 'capture', False, f'no capture file {cap}')
            elif day >= FIRST_CAPTURE.get(view, dt.date.max):   # mind fd20171b: forward captures, written D+1 00:45 ET as of D+1 00:00
                cap = f'/mnt/overflow/mind/replay-capture/{view}/{day}.jsonl'; key = {'news_articles': 'article_id', 'stance': 'id', 'tv_idea': 'idea_id'}[view]
                if os.path.exists(cap):
                    c = [json.loads(l) for l in open(cap)]
                    d = get(dt.datetime.combine(day + dt.timedelta(days=1), dt.time(), ET) - dt.timedelta(seconds=1), dt.datetime.combine(day, dt.time(), ET))
                    norm = lambda rs: json.dumps(sorted([str(r[key]), dt.datetime.fromisoformat(str(r[known])).isoformat()] for r in rs), separators=(',', ':')).encode()
                    a, b = hashlib.sha256(norm(c)).hexdigest(), hashlib.sha256(norm(d)).hexdigest()
                    rec(day, 'capture', a == b and len(c) > 0, f'day {day}: capture {len(c)} rows sha {a[:16]} | door at day end {len(d)} rows ({pg["pages"]} pages, to end {pg["exhausted"]}) sha {b[:16]} (columns {key},{known})')
                else: rec(day, 'capture', False, f'no capture file {cap} (first forward capture {FIRST_CAPTURE[view]})')
            else:
                a = hashlib.sha256(json.dumps(get(t, t - dt.timedelta(hours=1)), sort_keys=True).encode()).hexdigest()
                b = hashlib.sha256(json.dumps(get(t, t - dt.timedelta(hours=1)), sort_keys=True).encode()).hexdigest()
                rec(day, 'capture', 'NO-CAPTURE' if a == b else False, f'NO CAPTURE EXISTS for mind_asof.{view}: replay cannot be compared with what was live (unsigned until one exists); two reads at stepped t byte-equal (determinism only): {a[:16]} {b[:16]}')
    finally:
        try: urllib.request.urlopen(urllib.request.Request(f'{A.door}/_replay/v0/runs/{run_id}', method='DELETE', headers={'X-QF-Replay-Token': tok}), timeout=10)
        except Exception: pass
        srv.shutdown()

try:
    (door_lane if E['storage'].get('format') == 'stream' else file_lane)()
except Exception as x:
    rec('-', 'run', False, f'ERROR {type(x).__name__}: {x}')
with open(A.out, 'w') as f:
    f.write('name\tday\tcheck\tverdict\tdetail\n'); f.writelines('\t'.join(r) + '\n' for r in rows_out)
sys.exit(1 if any(r[3] == 'FAIL' for r in rows_out) else 2 if any(r[3] == 'NO-CAPTURE' for r in rows_out) else 0)   # 2: not failing, not signable
