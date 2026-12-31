"""Data-supply watchdog (Ben #massive 2026-10-26: "watch dogs to insure the health of all the interconnected services and agents
that are providing the data sets namely quantum data bellwether mind and apis ... keep a registry of ... what data sets each desk
thread is using"). Script only; an LLM turn is spent only when something changes.

usage: watchdog.py            sweep sources + registry status; DM massive on NEW actionable failures only (recoveries silent; probe errors exit 2) (cron */30)
       watchdog.py usage      rebuild data/registry/usage.json: dataset -> tradedesk projects/threads that reference it (nightly)
       watchdog.py report     print the current sweep without alerting

Checks (each yields key -> (ok, detail)):
  apis         gateway GET /health ok
  bellwether   GET /health status ok, newest write < 10 min, watched lanes under their max age
  mind         API /health ok; lane-health log written < 1 h ago; no lane verdict matching BAD
  quantum-data raw corpus (server5 /mnt/store/zpolygon) newest day per lane within 2 business days (lands next morning)
  registry     status.json STALE / MISSING datasets (from build_catalog.py, run first)
Writes .cache/watchdog_status.json; state in .cache/watchdog_state.json. A failure whose dataset a desk uses names that desk.
"""
import datetime as dt, glob, io, json, os, re, subprocess, sys, time, urllib.request
import pandas as pd
from zoneinfo import ZoneInfo
# EDGAR closures by executive order, absent from the federal-holiday rule (SEC notices; EDGAR accepts no filings)
SEC_CLOSED = {dt.date(2025, 1, 9), dt.date(2025, 12, 24), dt.date(2025, 12, 26), dt.date(2026, 12, 24)}
def _fed_holiday(d):
    if d in SEC_CLOSED:
        return True
    from pandas.tseries.holiday import USFederalHolidayCalendar
    return d in set(USFederalHolidayCalendar().holidays(f'{d.year}-01-01', f'{d.year}-12-31').date)
ET = ZoneInfo('America/New_York')
def _news_quiet(et):
    """True when a 2 h window with no company news is normal: the US stock market is shut that day, or it closed early and the window
    starts after that close (12-24: last Benzinga item 16:17, last GlobeNewswire 16:51 ET, both stored on time, both alerted)."""
    c = pd.read_parquet(ROOT + 'data/refdata/us_equity_rth_sessions_v2.parquet', columns=['date', 'half_day', 'close_ns', 'known_at']).sort_values('known_at', kind='stable')
    c = c[c['date'].astype(str) == str(et.date())]
    if not len(c):
        return False   # day not in the calendar: keep the alarm
    r = c.iloc[-1]   # the newest version of the day: a holiday can be announced after the calendar was made
    if pd.isna(r.close_ns):
        return True
    return bool(r.half_day) and et.value - 2 * 3600 * 10**9 >= int(r.close_ns)

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'
REG = ROOT + 'data/registry/'
STATUS, STATE, USAGE = ROOT + '.cache/watchdog_status.json', ROOT + '.cache/watchdog_state.json', REG + 'usage.json'
# 12-20: massive .cache lives on server6 (massive-state/cache; the MCP and k8s jobs read it there, cache_backup copies it to the
# NAS hourly). This host cron writes status to both copies, and keeps its state on server6 when that mount is up.
S6CACHE = '/mnt/server6_nvme_c/massive-state/cache/'
if os.path.isdir(S6CACHE):
    STATE = S6CACHE + 'watchdog_state.json'
ATC = 'http://192.168.1.168:3030'
TD = '/mnt/nas/data/code/tradedesk'
BW_LANES = {'kalshi/book': 3600, 'kalshi/trades': 3600, 'kalshi/price_changes': 3600, 'polymarket/book': 3600,
            'kalshi/markets': 7 * 3600,  # ~6h refresh; 6h limit tripped on 149s jitter 10-27
            'kalshi/capture_health': 3600, 'polymarket/capture_health': 3600}
RAW = ['us_stocks_sip/trades_v1', 'us_stocks_sip/quotes_v1', 'us_stocks_sip/minute_aggs_v1', 'us_options_opra/day_aggs_v1',
       'us_options_opra/trades_v1', 'global_crypto/trades_v1', 'global_crypto/minute_aggs_v1']   # benzinga_news_v1 RETIRED 2026-08-21 (memo 583034e2)
BW_GAP = {'kalshi/book': 1200, 'kalshi/trades': 1800, 'kalshi/price_changes': 1200, 'polymarket/book': 1200}   # max seconds between writes
MIND_LAG = 900
MIND_LOG ='/mnt/fast/mind-data/logs/server5/mind-lane-health.log'
BAD = re.compile(r'STALL|FAIL|DEAD|ERROR|DOWN|BEHIND|STUCK|BROKEN|LATE|MISSING', re.I)


def get(url, t=10):
    return json.load(urllib.request.urlopen(url, timeout=t))


def chk(fn):
    try:
        return fn()
    except Exception as e:
        return {fn.__name__: (False, 'probe error: %s: %s' % (type(e).__name__, str(e)[-160:]))}


def apis():
    try:
        j = get('http://192.168.1.168:8091/health', 30)
    except Exception:
        time.sleep(20); j = get('http://192.168.1.168:8091/health', 45)
    return {'apis/gateway': (bool(j.get('ok')), '%d slugs' % len(j.get('apis') or []))}


def rest_proxy():
    # server4:24402 logging pass-through that live books call for Massive REST (rest_proxy/proxy.py, 2026-11-18)
    try:
        j = get('http://192.168.1.168:24402/healthz', 15)
    except Exception:
        time.sleep(10); j = get('http://192.168.1.168:24402/healthz', 30)
    return {'massive/rest_proxy': (bool(j.get('ok')), 'healthz ok' if j.get('ok') else 'healthz not ok')}


def intake():
    # intake_consolidate runs every 10 min in massive-loop and writes intake/_status/_UNREGISTERED.tsv last; a crash there
    # (a desk row it cannot parse) silently froze every desk's dataset_id view on 11-18. Stale > 40 min = FAIL.
    p = ROOT + 'data/registry/intake/_status/_UNREGISTERED.tsv'
    age = (time.time() - os.path.getmtime(p)) / 60 if os.path.exists(p) else 1e9
    return {'registry/intake_consolidate': (age < 40, 'last run %.0f min ago' % age if age < 1e8 else 'never ran')}


def kalshi_closed(t_ms):
    # Kalshi closes itself every Thursday 03:00-05:00 ET (its /exchange/schedule; bellwether 11-05) -- no writes is correct then
    t = dt.datetime.fromtimestamp(t_ms / 1e3, dt.timezone.utc).astimezone(ET)
    # +15 min grace: the first trades after the 05:00 reopen take minutes to land (false FAIL 12-17 05:01:55, trades back by 05:03)
    return t.weekday() == 3 and (3 <= t.hour < 5 or (t.hour == 5 and t.minute < 15))


def kalshi_inactive():
    if kalshi_closed(time.time() * 1e3): return True
    try: return get('https://api.elections.kalshi.com/trade-api/v2/exchange/status').get('exchange_active') is False
    except Exception: return False


def bellwether():
    j = get('http://192.168.1.26:8087/health')
    stalled = j.get('stalled_lanes') or []
    if stalled and all(l.startswith('kalshi/') for l in stalled) and kalshi_inactive():
        j['status'], j['stalled_lanes'] = 'ok', []
    # 'degraded' with no stalled_lanes = only its heartbeat read was slow (NAS latency), capture is fine (10-26 21:30)
    ok = j.get('status') == 'ok' or (j.get('status') == 'degraded' and not j.get('stalled_lanes'))
    age = j.get('age_seconds')  # 0 is a real age (write this second), so no `or` fallback
    out = {'bellwether/capture': (ok and age is not None and age < 600,
                                  'status %s, newest write %ss ago, stalled %s' % (j.get('status'), 'n/a' if age is None else round(age),
                                                                                  j.get('stalled_lanes') or '-'))}
    for lane, mx in BW_LANES.items():
        a = (j.get('lanes') or {}).get(lane)
        out['bellwether/' + lane] = (a is not None and (a < mx or lane.startswith('kalshi/') and kalshi_inactive()), 'age %s s (max %d)' % (None if a is None else round(a), mx))
    # patchiness: part files are named <epoch ms>-...; the largest gap between consecutive writes over the last 24 h.
    # date= partitions are UTC days: reading local dates missed the new partition after 20:00 ET (false 30-min gap 10-26).
    now = time.time() * 1000
    utc = dt.datetime.now(dt.timezone.utc).date()
    for lane, mx in BW_GAP.items():
        v, k = lane.split('/')
        ts = sorted(int(f.split('-', 1)[0]) for d in (utc - dt.timedelta(days=1), utc)
                    for f in (os.listdir('/mnt/nas/data/bellwether/venue=%s/date=%s/kind=%s' % (v, d, k))
                              if os.path.isdir('/mnt/nas/data/bellwether/venue=%s/date=%s/kind=%s' % (v, d, k)) else [])
                    if f[:13].isdigit())
        ts = [t for t in ts if t > now - 86400e3] + [now]
        gaps = [(b - a, a) for a, b in zip(ts, ts[1:])
                if not (v == 'kalshi' and any(kalshi_closed(x) for x in range(int(a), int(b) + 1, 600000)))]   # gap overlapping the weekly close
        g, at = max(gaps) if len(ts) > 1 else (86400e3, now)
        out['bellwether/gap/' + lane] = (g < mx * 1e3, 'largest write gap 24h: %.0f min at %s (max %d min), %d files' % (
            g / 6e4, time.strftime('%m-%d %H:%M', time.localtime(at / 1e3)), mx // 60, len(ts) - 1))
    return out


def mind():
    out = {'mind/api': (get('http://192.168.1.42:8117/health').get('status') == 'ok', 'GET :8117/health')}
    lines = subprocess.run(['tail', '-300', MIND_LOG], capture_output=True, text=True).stdout.splitlines()
    last, verdict = None, {}
    for ln in lines:
        p = ln.split(None, 4)
        if len(p) >= 4 and p[1].startswith('⚠'):   # "<ts> ⚠️ <lane> <VERDICT> ..." warning lines
            p = [p[0]] + p[2:]
        if len(p) >= 3 and re.match(r'\d{4}-\d\d-\d\dT', p[0]):
            last = p[0]
            verdict[p[1]] = (p[2], ln[:200])
    age = (pd.Timestamp.now(tz='UTC') - pd.Timestamp(last)).total_seconds() if last else 1e9
    out['mind/lane-health'] = (age < 3600, 'last sweep %s (%.0f min ago)' % (last, age / 60))
    for lane, (v, ln) in verdict.items():
        if BAD.search(v):
            out['mind/' + lane] = (False, ln)
    # delay: lanes that report "<N>s|m|h behind"
    for lane, (v, ln) in verdict.items():
        m = re.search(r'(\d+(?:\.\d+)?)\s*(s|m|min|h)\b[^|]{0,12}behind', ln)
        if m:
            sec = float(m.group(1)) * {'s': 1, 'm': 60, 'min': 60, 'h': 3600}[m.group(2)]
            out['mind/lag/' + lane] = (sec <= MIND_LAG, '%.0fs behind (max %d) | %s' % (sec, MIND_LAG, ln[:120]))
    return out


def quantum_data():
    out, today = {}, pd.Timestamp.now(tz='America/New_York').normalize().tz_localize(None)
    y = today.year
    for lane in RAW:
        fs = [f for yy in (y - 1, y) for f in glob.glob('/mnt/store/zpolygon/%s/%d/*/*.parquet' % (lane, yy))]
        if not fs:
            fs = [f for yy in (y - 1, y) for f in glob.glob('/mnt/store/zpolygon/%s/%d/*/*/*.parquet' % (lane, yy))]
        newest = max((os.path.basename(f)[:10] for f in fs), default=None)
        lag = len(pd.bdate_range(pd.Timestamp(newest) + pd.Timedelta(days=1), today)) - 1 if newest else 99
        # lands the next morning: 1 bday behind is normal; >2 (holiday slack) is a fault
        out['quantum-data/raw/' + lane] = (lag <= 2, 'newest %s, %d business days behind' % (newest, lag))
    return out


def registry():
    if '--catalog' in sys.argv:
        # server5-only copies: sources live on server5-local /mnt/store, which the 07:00 k8s regen pod cannot see
        subprocess.run([sys.executable, REG + 'builders/copy_sector_etf_iv.py'], capture_output=True, text=True, timeout=120, cwd=REG)
        subprocess.run([sys.executable, REG + 'build_catalog.py'], capture_output=True, text=True, timeout=1500, cwd=REG)
        subprocess.run([sys.executable, REG + 'rule_gaps.py', '0'], capture_output=True, text=True, timeout=300, cwd=REG)   # _RULE_GAPS.tsv follows each catalog
    s = json.load(open(REG + 'status.json'))
    out = {'registry/catalog': (True, 'generated %s %s' % (s['generated'], s['by_status']))}
    nm = s['by_status'].get('MISSING', 0)
    if nm > 20:   # 11-18: a catalog built where the roots are not mounted marked 106 MISSING at once. Mass MISSING = instrument fault, one line, not 100 dataset FAILs
        out['registry/catalog'] = (False, 'INSTRUMENT: %d MISSING in catalog generated %s -- a lost view, not lost data; rebuild build_catalog.py on server5' % (nm, s['generated']))
        return out
    import heartbeat
    for n in heartbeat.BEATS:   # read now, not when the catalog was built
        out['dataset/' + n] = heartbeat.judge(n)
    for e in s['datasets']:
        if e['status'] == 'STALE' and e['name'] in heartbeat.BEATS:
            continue
        if e['status'] not in ('OK', 'HELD', 'QUARANTINE'):   # QUARANTINE = registered as never-current (meta cadence STATIC-QUARANTINE); HELD = refresh deliberately paused (meta 'held'); not a fault
            out['dataset/' + e['name']] = (False, '%s age %s d, refresh "%s", upstream %s' %
                                           (e['status'], e['age_days'], str(e['refresh'])[:60], e['upstream']))
    # file mtime moves when either chamber appends, so a dead Senate leg hides behind fresh House rows
    import pandas as pd
    c = pd.read_parquet(ROOT + 'data/refdata/congress_ptr_firstseen.parquet', columns=['chamber', 'first_seen_at'])
    for ch, t in c.groupby('chamber').first_seen_at.max().items():
        age = (pd.Timestamp.now(tz='UTC') - t).total_seconds() / 86400
        # Senate files ~0.7 PTRs/day with recess gaps up to 17.1 d (measured 10-22..12-13); House max gap 5.0 d
        out['dataset/congress_ptr_firstseen/' + ch] = (age <= (21 if ch == 'Senate' else 6), 'newest first_seen %s (%.1f d)' % (t.strftime('%Y-%m-%d %H:%MZ'), age))
    out.update(fwdlog_writer_lag())
    out.update(regime_writer_lag())
    out.update(regime_restated())
    out.update(snapshot_restated())
    return out


FWD = '/mnt/nas/data/quantum/regime-atlas/forward-log/codes/'
FWD_LOG = ROOT + 'data/refdata/_writer_lag/regime_atlas_codes_fwdlog_v1.tsv'


REGIME = ROOT + 'data/refdata/regime/'
REGIME_V2 = ('etf_trend_v2', 'factor_v2', 'macro_v2', 'vix_v2', 'iv_v3', 'weekly_v2', 'factor_ff_v2')


def regime_writer_lag():
    """regime_label_* v2 (registry avail = available_at + 5400 s, massive 11-27): log each rewrite of each file (mtime vs the newest
    available_at at or before it) once, and FAIL when a write lands more than 80 min after that stamp -- the offset no longer covers it."""
    import pyarrow.parquet as pq
    lg = ROOT + 'data/refdata/_writer_lag/regime_label_v2.tsv'
    os.makedirs(os.path.dirname(lg), exist_ok=True)
    seen = set(open(lg).read().splitlines()[1:]) if os.path.exists(lg) else (open(lg, 'w').write('file\tmtime_utc\tstamp_utc\tlag_s\n') and set())
    seen = {'\t'.join(x.split('\t')[:2]) for x in seen}
    worst = (0, '')
    for n in REGIME_V2:
        p = REGIME + 'regime_label_%s.parquet' % n
        mt = pd.Timestamp(os.stat(p).st_mtime, unit='s', tz='UTC')
        a = pd.to_datetime(pq.read_table(p, columns=['available_at']).column(0).to_pandas(), utc=True)
        a = a[a <= mt].max()
        lag = (mt - a).total_seconds()
        if '%s\t%s' % (n, mt.isoformat()) not in seen:
            open(lg, 'a').write('%s\t%s\t%s\t%.0f\n' % (n, mt.isoformat(), a.isoformat(), lag))
        if lag < 86400 and lag > worst[0]:   # a lag >= 1 day = no new row that run (holiday / weekly / monthly label), not a late write
            worst = (lag, n)
    return {'dataset/regime_label_v2/writer_lag': (worst[0] <= 4800, 'max write lag %.0f s (%s); registry offset 5400 s, alarm 4800 s; log %s' % (worst[0], worst[1], lg))}


def uncaptured_inputs(reg=None, snap=None, now=None):
    """asof_inputs.tsv files the capture loop has captured before but no longer does. split_factors_pit_v1 went uncaptured from 12-22 08:52:
    its folder was not mounted in the loop pod, and snapshot_inplace skips a missing path silently (quantum-data aca241d1, 12-23).
    FAIL when a file is more than 3 h newer than the capture stamp (the loop's own per-file gap is 2 h). Row-stamped files need no capture."""
    reg = reg or ROOT + 'data/registry/asof_inputs.tsv'; snap = snap or ROOT + 'data/refdata/_snapshots/'; now = now or time.time()
    bad, n = [], 0
    L = [l.rstrip('\n').split('\t') for l in open(reg)]
    for f in {f[0]: f for f in L}.values():   # a name listed twice: the last path wins, as in snapshot_inplace
        if f[0] == 'name' or len(f) < 2 or f[1].endswith(('/', '.jsonl')) or (len(f) > 4 and f[4].startswith(('available_at column', 'filed_at <='))): continue
        sd = snap + f[0] + '/'
        if os.path.exists(sd + '_retired'): continue
        try:
            st = open(sd + '.src_mtime').read().strip(); mt = os.stat(f[1]).st_mtime
        except OSError:
            continue   # never captured, or the source is not on this host
        n += 1
        if st != repr(mt) and mt > float(st) and now - mt > 3 * 3600: bad.append('%s (file %s, last capture stamp %s)' % (f[0], *(time.strftime('%m-%d %H:%M', time.localtime(x)) for x in (mt, float(st)))))
    return {'uncaptured_inputs': (not bad, '%d inputs checked; %s' % (n, 'not captured: ' + ', '.join(bad) if bad else 'all captured'))}


def regime_restated():
    """quantum-reviewer@0c22f10 C1: the regime_label_* v2 files are rewritten in place daily, and a restated old row keeps its old
    available_at, which the 5400 s offset cannot catch. Diff every capture against the one before it, and the live file against the
    newest capture, on key date; any row present in both whose values differ, or any row dropped, FAILs that lane.
    factor_ff_v2 (quantum-reviewer@a44c5e8): its 42 forward-dated rows (available_at 2026-12-01/12-31) are covered by the same diff,
    so a change to one at the first capture at or after 2026-12-01 12:15Z FAILs it."""
    import csv, pyarrow.parquet as pq
    def rd(p):
        d = pq.read_table(p).to_pandas()
        d = d.reset_index() if d.index.name == 'date' else d
        return d.set_index('date').sort_index()
    out = {}
    for n in REGIME_V2:
        sd = ROOT + 'data/refdata/_snapshots/regime_data_regime_label_%s_parquet/' % n
        try:
            caps = list(csv.DictReader(open(sd + '_captures.tsv'), delimiter='	')); files = [sd + r['file'] for r in caps]
        except OSError as x:
            out['dataset/regime_label_%s/restated' % n] = (False, 'no captures: %s' % x); continue
        live = REGIME + 'regime_label_%s.parquet' % n   # NAS copy = hourly backup of fast6c: older than the last capture = not copied yet, not a
        try:                                            # drop (12-23 07:31: five false FAILs), as in snapshot_restated
            stale = bool(caps) and os.path.getmtime(live) < pd.Timestamp(caps[-1]['capture_at']).timestamp()
        except OSError:
            stale = False   # a missing live file still FAILs as unreadable below
        files += [] if stale else [live]
        bad, pairs = [], 0
        prev = None
        for f in files:
            try:
                cur = rd(f)
            except Exception as x:
                bad.append('%s: unreadable %s' % (os.path.basename(f), str(x)[:80])); prev = None; continue
            if prev is not None:
                com = prev.index.intersection(cur.index)
                cols = prev.columns.intersection(cur.columns)
                a, b = prev.loc[com, cols], cur.loc[com, cols]
                k = int((~((a == b) | (a.isna() & b.isna()))).any(axis=1).sum())
                gone = len(prev.index.difference(cur.index))   # a deleted row is a restatement too
                pairs += 1
                if k or gone:
                    bad.append('%s: %d restated, %d dropped' % (os.path.basename(f), k, gone))
            prev = cur
        out['dataset/regime_label_%s/restated' % n] = (not bad, '%d capture pairs diffed on date; %s' % (pairs, '; '.join(bad) or '0 restated rows'))
    return out


LIVE_REFDATA = '/mnt/server6_nvme_c/massive-refdata/'


def live_refdata(f):
    """The live refdata file where this host mounts it, else the NAS copy: that one is an hourly backup, and a read just after the backup
    replaced it failed (earnings_calendar_pit_v1 read as unreadable at the 09:30 run on 12-23, after the 09:26 rename)."""
    return LIVE_REFDATA + f if ROOT.startswith('/mnt/nas/') and os.path.exists(LIVE_REFDATA + f) else ROOT + 'data/refdata/' + f


SNAP_LANES = {'levinv_etfs_pit': (['date', 'ticker'], 'date', '2026-11-16'),   # lane: (key, period col or None, pit_from or None); signed quantum-reviewer@d31b31d
              'splits': (['ticker', 'execution_date'], None, None),          # quantum-reviewer@c26e58b: sticky diff (vendor id ignored: regenerated)
              'stock_spread_daily_v1': (['date', 'ticker'], None, None),     # quantum-reviewer@c26e58b: sticky diff
              # quantum-reviewer b9eb1cd3 (11-27, signed @382b103), massive/p8i plan:P18: sticky capture diffs on the four signed lanes
              'earnings_calendar_pit_v1': (['ticker', 'report_date', 'session', 'time', 'available_at'], None, None),   # append-only: any changed or dropped row FAILs
              'sec_13d_filings': (['accession'], None, None),
              'benzinga_earnings_schedule': (['ticker', 'date'], None, None),   # SNAP_PAST. ENABLED 12-06 (quantum-navigator b13b593e, plan
              #   step 3: a leaking lane is not served): its 24 captures 11-15..12-06 hold 3 past-event value changes and 10 past events
              #   dropped, so the lane is revoked at once (sticky); 127 events first appear after their event date (median 3 d, max 43).
              #   Replacement: earnings_calendar_pit_v1 (append-only key) once re-signed.
              'benzinga_ratings_full': (['benzinga_id'], None, None)}         # SNAP_STAMP: a value change must move last_updated
SNAP_IGNORE = {'splits': ['id'], 'benzinga_earnings_schedule': ['last_updated']}   # schedule: visibility is date+time; a last_updated touch is no restatement
# benzinga_earnings_schedule is visible only at event time (reviewer b9eb1cd3), so the vendor rewriting a FUTURE event is the rule
# working; an event dated before the earlier capture's ET date that changes or disappears is a restatement.
SNAP_PAST = {'benzinga_earnings_schedule': 'date'}
# avail = vendor last_updated (benzinga_ratings_full): a key whose values change while last_updated stays put is a silent restatement;
# a change that moves last_updated is a new version, visible from that stamp. A dropped key FAILs either way.
SNAP_STAMP = {'benzinga_ratings_full': 'last_updated'}
# one-time signed restamp, lane: (column, UTC cut). The one pair that straddles the cut is compared without that column; every other column and
# every later pair is compared in full. sec_13d_filings: available_at = EDGAR release, not acceptance (navigator a3d5a408).
SNAP_RESTAMP = {'sec_13d_filings': ('available_at', '2026-12-25T23:14:00Z')}
# captures withdrawn by a signed recompute: left out of the pair diff (the capture log itself stays append-only, Ben 12-08)
SNAP_SUPERSEDED = {'earnings_calendar_pit_v1': {'2026-12-11T1135.parquet': 'first report-time backfill (sha 711205c0), REJECTED by quantum-reviewer 0f9ad18; recompute 0e49a7d6 is capture 1140, live in gen 20337baac437'}}
# lanes over snapshot_inplace's CAP_MB (no captures): per-partition digests of the live file, kept in .cache/digest_<name>.json and
# compared whenever the file's mtime moves. A partition whose digest changes or that disappears FAILs (restated, sticky).
DIGEST_LANES = {'stock_spread_daily_v2': ('date',)}   # reviewer b9eb1cd3 (signed @382b103): 252 MB, shards written once   # columns the vendor regenerates with no value content (splits id: ~390 keys/capture)
SHA_PINS = {'ticker_details_snapshot': 'eebfd8f82de7856388afcf73db130274cd0a10fcdb17d9057c87dd3388943588',   # quantum-reviewer@c26e58b: a new write needs a new entry
            'ticker_details_snapshot_v2': '970ec7d8153822acf9e4bfea75786673aed94953ded084c733c3626cb7d038c3',   # stage-td (massive/p15e): TPC/BCPC refetched
            }
# monthly append rule (quantum-reviewer f28cde71, signed @a3f4658): the live file passes when it is the signed base, or the signed
# base (a frozen copy, sha pinned) as an exact row prefix plus appended rows that (2) are dated after the base's max date, each the
# last weekday of its month, (3) were written after 00:00 ET on the 1st of the month after that date (file mtime), (4) carry
# source reference_asof, no duplicate (date,ticker), same columns and dtypes. Anything else is a new .next for the reviewer.
APPEND_PINS = {'levinv_etfs_asof_v1': ('69c3758c8f3630827312c9b10b3088622b22bfb7f67c75d35f75d7d9b871f971', 38294, '2026-11-30',
                                       'data/refdata/_signed/levinv_etfs_asof_v1_69c3758c8f36.parquet')}   # @a3f4658, 12-22


def snapshot_restated():
    """Integrity of snapshot-captured refdata lanes in the registry (plan:P18): diff each capture vs the previous one and the live
    file vs the newest capture on the key; a changed or dropped row FAILs (restated). writer_lag: a capture must not carry a row
    dated after its own ET date (the daily period rule makes row D visible at D's close, so a row landing later than that FAILs)."""
    import csv, pyarrow.parquet as pq
    out = {}
    cache_p = ROOT + '.cache/snapshot_restated.json'   # a lane is re-diffed only when its captures or live file change (spread is 5.8M rows); pair results cached separately
    try:
        cache = json.load(open(cache_p))
    except (OSError, ValueError):
        cache = {}
    for n, (key, pc, pf) in SNAP_LANES.items():
        sd = ROOT + 'data/refdata/_snapshots/%s/' % n
        try:
            sig = '%s|%s' % (os.path.getmtime(sd + '_captures.tsv'), os.path.getmtime(ROOT + 'data/refdata/%s.parquet' % n))
        except OSError:
            sig = None
        c = cache.get(n)
        if sig and c and c.get('sig') == sig and c.get('ok') is True:   # a FAIL is always recomputed, never served from cache
            for k, v in c['out'].items():
                out[k] = tuple(v)
            continue
        before = set(out)
        bad, late, pairs, prev, seen, appended = [], [], 0, None, set(), []
        prev_ca = None
        try:
            caps = list(csv.DictReader(open(sd + '_captures.tsv'), delimiter='	'))
            caps = [r for r in caps if r['file'] not in SNAP_SUPERSEDED.get(n, {})]
        except OSError as x:
            out['dataset/%s/restated' % n] = (False, 'no captures: %s' % x); continue
        pc_cache = c.get('pairs', {}) if c else {}   # per capture pair (both files' mtimes): a new capture costs one pair, not all
        new_pairs = {}
        rows = caps + [{'file': None, 'capture_at': None}]
        fs = [sd + r['file'] if r['file'] else live_refdata('%s.parquet' % n) for r in rows]
        def pid(a, b):
            try:
                return '%s@%s|%s@%s' % (os.path.basename(a), os.path.getmtime(a), os.path.basename(b), os.path.getmtime(b))
            except OSError:
                return None
        pids = [None] + [pid(fs[i - 1], fs[i]) for i in range(1, len(fs))]
        for i, (r, f) in enumerate(zip(rows, fs)):
            if r['file'] is None and caps and caps[-1].get('capture_at'):   # the NAS copy is the hourly backup of fast6c's live file
                try:                                                       # (12-19): older than the last capture = not copied yet, not a drop
                    if os.path.getmtime(f) < pd.Timestamp(caps[-1]['capture_at']).timestamp():
                        continue
                except OSError:
                    pass
            need = pc or (pids[i] not in pc_cache if i else False) or (i + 1 < len(fs) and pids[i + 1] not in pc_cache)
            if not need:   # both pairs touching this file are cached and the lane has no period column: no read
                if i and pids[i]:
                    kg = pc_cache[pids[i]]; new_pairs[pids[i]] = kg; pairs += 1
                    if kg[0] or kg[1]:
                        bad.append('%s: %d restated, %d dropped' % (os.path.basename(f), kg[0], kg[1]))
                prev, prev_ca = None, r['capture_at']; continue
            try:
                d = pq.read_table(f).to_pandas()
            except Exception as x:
                bad.append('%s unreadable %s %s' % (os.path.basename(f), type(x).__name__, str(x)[-100:])); prev = None; continue
            if pc:
                d[pc] = pd.to_datetime(d[pc]).dt.strftime('%Y-%m-%d')
            if r['capture_at'] and pc:
                ce = pd.Timestamp(r['capture_at']).tz_convert('America/New_York').strftime('%Y-%m-%d')
                if d[pc].max() > ce:
                    late.append('%s carries %s' % (r['file'], d[pc].max()))
                for D in sorted(set(d[pc]) - seen) if pf else ():   # append-mtime (quantum-reviewer@d31b31d): D's rows must first appear by D+1 00:00 ET
                    if D >= pf:
                        appended.append('%s@%s' % (D, pd.Timestamp(r['capture_at']).tz_convert('America/New_York').strftime('%m-%d %H:%M')))
                        if ce > D:
                            late.append('%s first appeared %s ET (after %s 24:00)' % (D, ce, D))
                seen |= set(d[pc]) if pf else set()
            ds = d.astype(str)   # per key: sum of row hashes (uint64, wraps), so duplicate keys compare as a multiset
            if i and pids[i] in pc_cache:
                k, gone = pc_cache[pids[i]]; new_pairs[pids[i]] = [k, gone]; pairs += 1
                if k or gone:
                    bad.append('%s: %d restated, %d dropped' % (os.path.basename(f), k, gone))
            elif prev is not None:
                cols = [c for c in ds.columns if c in prev_cols and c not in SNAP_IGNORE.get(n, ())]
                if n in SNAP_RESTAMP and prev_ca:
                    col, cut = SNAP_RESTAMP[n]; now = r['capture_at'] or pd.Timestamp.now(tz='UTC')
                    if pd.Timestamp(prev_ca) < pd.Timestamp(cut) <= pd.Timestamp(now):
                        cols = [c for c in cols if c != col]
                a, b = prev_ds, ds
                if n in SNAP_PAST and prev_ca:   # only events dated before the earlier capture's ET date
                    cut = pd.Timestamp(prev_ca).tz_convert('America/New_York').strftime('%Y-%m-%d')
                    a, b = a[a[SNAP_PAST[n]].str[:10] < cut], b[b[SNAP_PAST[n]].str[:10] < cut]
                def kh(x, cs):
                    return x[key].assign(_h=pd.util.hash_pandas_object(x[cs], index=False).values).groupby(key)['_h'].sum()
                cur, pv = kh(b, cols), kh(a, cols)
                com = pv.index.intersection(cur.index)
                diff = pv.loc[com] != cur.loc[com]
                if n in SNAP_STAMP:   # a change that moved the stamp is a new version, not a restatement
                    diff = diff & (kh(a, [SNAP_STAMP[n]]).loc[com] == kh(b, [SNAP_STAMP[n]]).loc[com])
                k = int(diff.sum()); gone = len(pv.index.difference(cur.index))
                pairs += 1
                if pids[i]:
                    new_pairs[pids[i]] = [k, gone]
                    try:   # 12-23: bank each new pair at once; a run killed by the 900 s timeout (23:30, 00:00 on 12-23: spread lane, 3 x 5.8M rows) kept nothing and the next run redid it
                        cache.setdefault(n, {}).setdefault('pairs', {})[pids[i]] = [k, gone]
                        json.dump(cache, open(cache_p + '.part', 'w')); os.replace(cache_p + '.part', cache_p)
                    except OSError:
                        pass
                if k or gone:
                    bad.append('%s: %d restated, %d dropped' % (os.path.basename(f), k, gone))
            prev, prev_ds, prev_cols, prev_ca = True, ds, set(ds.columns), r['capture_at']
        out['dataset/%s/restated' % n] = (not bad, '%d capture pairs diffed on %s; %s' % (pairs, '+'.join(key), '; '.join(bad) or '0 restated rows'))
        if pc:
            out['dataset/%s/writer_lag' % n] = (not late, '; '.join(late) or 'every date >= %s first appeared by its own 24:00 ET (%s); no capture carries a later-dated row' % (pf, ', '.join(appended[-12:])))
        mine = {k: out[k] for k in set(out) - before}
        cache[n] = {'sig': sig, 'ok': all(v[0] for v in mine.values()), 'out': mine, 'pairs': new_pairs}
    try:
        json.dump(cache, open(cache_p + '.part', 'w')); os.replace(cache_p + '.part', cache_p)
    except OSError:
        pass
    import hashlib
    for n, want in SHA_PINS.items():
        f = ROOT + 'data/refdata/%s.parquet' % n
        try:
            h = hashlib.sha256(open(f, 'rb').read()).hexdigest()
        except OSError as x:
            h = 'unreadable %s' % x
        out['dataset/%s/restated' % n] = (h == want, 'sha %s (signed %s)' % (h[:12], want[:12]))
    for n, (want, nrows, maxd, base) in APPEND_PINS.items():
        out['dataset/%s/restated' % n] = append_pin_check(ROOT + 'data/refdata/%s.parquet' % n, want, nrows, maxd, ROOT + base)
    out.update(digest_restated())
    return out


def append_pin_check(f, want, nrows, maxd, base):
    """APPEND_PINS rule for one file -> (ok, detail)."""
    import hashlib
    try:
        h = hashlib.sha256(open(f, 'rb').read()).hexdigest()
        if h == want:
            return True, 'sha %s = signed base (%d rows, max %s)' % (h[:12], nrows, maxd)
        if hashlib.sha256(open(base, 'rb').read()).hexdigest() != want:
            return False, 'signed base copy %s does not hash to %s' % (base, want[:12])
        b, d = pd.read_parquet(base), pd.read_parquet(f)
    except OSError as x:
        return False, 'unreadable %s' % x
    bad = []
    if list(d.columns) != list(b.columns) or list(d.dtypes.astype(str)) != list(b.dtypes.astype(str)):
        bad.append('columns/dtypes changed')
    elif len(d) < nrows or not d.iloc[:nrows].reset_index(drop=True).equals(b.reset_index(drop=True)):
        bad.append('first %d rows differ from the signed base' % nrows)
    else:
        new = d.iloc[nrows:]
        dates = pd.to_datetime(new['date']).dt.normalize().drop_duplicates()
        if (dates <= pd.Timestamp(maxd)).any():
            bad.append('appended dates not after %s' % maxd)
        lw = dates[dates != dates + pd.offsets.BMonthEnd(0)]
        if len(lw):
            bad.append('not last weekday of month: %s' % ', '.join(lw.dt.strftime('%Y-%m-%d')[:5]))
        if len(dates):
            m = pd.Timestamp(os.path.getmtime(f), unit='s', tz='UTC').tz_convert('America/New_York')
            due = (dates.max() + pd.offsets.MonthBegin(1)).tz_localize('America/New_York')
            if m < due:
                bad.append('written %s, before %s' % (m.strftime('%Y-%m-%d %H:%M ET'), due.strftime('%Y-%m-%d 00:00 ET')))
        if (new['source'] != 'reference_asof').any():
            bad.append('appended source not reference_asof')
        if d.duplicated(['date', 'ticker']).any():
            bad.append('%d duplicate (date,ticker)' % d.duplicated(['date', 'ticker']).sum())
    if bad:
        return False, 'sha %s: %s' % (h[:12], '; '.join(bad))
    return True, 'sha %s: signed base %s (%d rows) + %d appended rows, %s' % (h[:12], want[:12], nrows, len(d) - nrows,
                                                                             ', '.join(dates.dt.strftime('%Y-%m-%d')))


def digest_restated(root=None):
    """DIGEST_LANES (files over the snapshot cap, so no captures): sum of row hashes per partition (uint64, wraps; row order free),
    recomputed in 1M-row batches only when the live file's mtime moves. Columns are fixed at the baseline: a later column is ignored,
    a lost one FAILs. First sight records the baseline and passes."""
    import numpy as np, pyarrow.parquet as pq
    root = root or ROOT
    out = {}
    for n, (part,) in DIGEST_LANES.items():
        f, sp = root + 'data/refdata/%s.parquet' % n, root + '.cache/digest_%s.json' % n
        try:
            st = json.load(open(sp))
        except (OSError, ValueError):
            st = {}
        try:
            m = os.path.getmtime(f)
        except OSError as x:
            out['dataset/%s/restated' % n] = (False, 'probe error: %s' % x); continue
        if st.get('mtime') == m:
            out['dataset/%s/restated' % n] = tuple(st['last']); continue
        pf = pq.ParquetFile(f)
        cols = st.get('cols') or [c for c in pf.schema_arrow.names]
        lost = [c for c in cols if c not in pf.schema_arrow.names]
        acc = {}
        if not lost:
            for b in pf.iter_batches(batch_size=1_000_000, columns=cols):
                d = b.to_pandas()
                p = pd.to_datetime(d[part]).dt.strftime('%Y-%m-%d') if part in d else d[part].astype(str)
                h = pd.Series(pd.util.hash_pandas_object(d[cols], index=False).values, index=p.values)
                g = h.groupby(level=0)
                for k, v, c in zip(*(lambda a, b: (a.index, a.values, b.reindex(a.index).values))(g.sum(), g.size())):
                    o = acc.get(k, [0, 0]); acc[k] = [(o[0] + int(v)) % 2**64, o[1] + int(c)]
        old = st.get('parts', {})
        if lost:
            res = (False, 'columns lost since baseline: %s' % lost)
        elif not old:
            res = (True, 'baseline recorded: %d %s partitions' % (len(acc), part))
        else:
            chg = sorted(k for k in old if k in acc and acc[k] != old[k]); gone = sorted(k for k in old if k not in acc)
            res = (not chg and not gone, '%d partitions vs digest of %s; %d restated %s, %d dropped %s, %d new' %
                   (len(acc), st.get('at', '?'), len(chg), chg[:5], len(gone), gone[:5], len(set(acc) - set(old))))
        new = {'mtime': m, 'at': time.strftime('%Y-%m-%dT%H:%M:%S%z'), 'cols': cols, 'parts': acc or old, 'last': list(res)}
        try:
            json.dump(new, open(sp + '.part', 'w')); os.replace(sp + '.part', sp)
        except OSError:
            pass
        out['dataset/%s/restated' % n] = res
    return out


def fwdlog_writer_lag():
    """regime_atlas_codes_fwdlog_v1 (quantum-reviewer 11-27): the registry adds 300 s to logged_at because the writer stamps before the
    file is readable (measured 41-244 s). Log every date file's write lag (mtime - newest logged_at / ax12_logged_at) once, and FAIL when
    a file's lag exceeds 280 s, or a file is rewritten after its stamp (mtime moves with no new stamp) -- the 300 s offset no longer covers it."""
    import pandas as pd, pyarrow.parquet as pq
    os.makedirs(os.path.dirname(FWD_LOG), exist_ok=True)
    seen = {}
    if os.path.exists(FWD_LOG):
        for ln in open(FWD_LOG).read().splitlines()[1:]:
            f, mt = ln.split('\t')[:2]; seen[f] = mt
    else:
        open(FWD_LOG, 'w').write('file\tmtime_utc\tnewest_stamp_utc\tlag_s\tlogged_at\n')
    out, worst = {}, (0, '')
    for f in sorted(x for x in os.listdir(FWD) if x.endswith('.parquet'))[-10:]:
        mt = pd.Timestamp(os.stat(FWD + f).st_mtime, unit='s', tz='UTC')
        cols = [c for c in ('logged_at', 'ax12_logged_at') if c in pq.read_schema(FWD + f).names]
        t = pd.read_parquet(FWD + f, columns=cols)
        st = max(pd.to_datetime(t[c], utc=True, errors='coerce').max() for c in cols)
        lag = (mt - st).total_seconds()
        if seen.get(f) != mt.isoformat():
            open(FWD_LOG, 'a').write('%s\t%s\t%s\t%.0f\t%s\n' % (f, mt.isoformat(), st.isoformat(), lag, pd.Timestamp.now(tz='UTC').isoformat()))
        if f >= 'date=2026-11-14' and lag > worst[0]:
            worst = (lag, f)
    out['dataset/regime_atlas_codes_fwdlog_v1/writer_lag'] = (worst[0] <= 280, 'max write lag %.0f s (%s) over the newest 10 date files; registry offset 300 s, alarm 280 s; log %s' % (worst[0], worst[1], FWD_LOG))
    return out


# live refdata is fast6c (server5 host view); the NAS copy is its hourly backup (quantum-data e0b22050: writing the NAS left fast6c 80 h stale)
LAT_OUT = ('/mnt/server6_nvme_c/massive-refdata' if __import__('os').path.isdir('/mnt/server6_nvme_c/massive-refdata') else ROOT + 'data/refdata') + '/feed_latency.parquet'
# p50 alarm, seconds from source publish to our ingest (baselines measured 2026-10-26 17:15 over 6 h)
LAT_MAX = {  # news/polygon/polygon dropped 10-29: mind stopped polling Massive news (Ben, #apis 09:52)
           'news/benzinga/polygon': 60, 'news/globenewswire/globenewswire-rss': 600, 'news/prnewswire/prnewswire-rss': 600,
           'edgar/8-K': 180, 'edgar/form4': 180, 'edgar/other': 300, 'earnings/announcements': 180}
LAT_SQL = """with n as (select 'news/'||source||'/'||vendor f, extract(epoch from ingested_at-published_at) s from news_articles
 where ingested_at > now()-interval '2 hours' and published_at > now()-interval '3 hours'),
e as (select 'edgar/'||case when form_type in ('8-K','8-K/A') then '8-K' when form_type in ('4','4/A') then 'form4' else 'other' end f,
 extract(epoch from first_seen_at-filed_at) s from edgar_filing where first_seen_at > now()-interval '2 hours' and filed_at > now()-interval '3 hours')
select f,count(*),percentile_cont(0.5) within group(order by s),percentile_cont(0.9) within group(order by s),max(s)
from (select * from n union all select * from e) x group by f order by 1"""


# mind DB down (server7 pgdata ZFS-suspended 2026-11-08 03:00): every probe hangs to its timeout. touch this to skip the 4 mind-DB probes; rm when mind says the DSN serves.
MIND_DB_PAUSE = '/mnt/nas/data/code/forks/mcp_polygon/.cache/mind_db_paused'

GNW_URL = 'https://rss.globenewswire.com/RssFeed/orgclass/1/feedTitle/GlobeNewswire%20-%20News%20about%20Public%20Companies'
# mind's own filters (src/mind/news/sources.py): an English release tagged with a US listing, no law-firm solicitations
GNW_US = re.compile(r'^(?:NYSE(?:\s*(?:American|Arca|MKT))?|NASDAQ(?:\s*(?:GS|GM|CM))?|OTCQX|OTCQB|Cboe(?:\s*BZX)?)\s*:\s*[A-Z][A-Z0-9]{0,5}(?:\.[A-Z])?$', re.I)
GNW_SOL = re.compile(r'(?:investor|shareholder) alert|investors? (?:have|who|with|are)|class action|shareholder rights|law firm|notifies (?:shareholders|investors)|'
                     r'reminds (?:shareholders|investors)|lead plaintiff|securities fraud|investigation (?:of|on behalf)|deadline alert', re.I)


def _gnw_upstream(xml, now, lo_min=120, hi_min=10):
    """How many releases mind should have stored were published between lo_min and hi_min minutes before `now` (UTC). Feed holds the newest 20."""
    import email.utils, xml.etree.ElementTree as ET_
    n = 0
    for it in ET_.fromstring(xml).findall('./channel/item'):
        lang = next((c.text for c in it if c.tag.rsplit('}', 1)[-1] == 'language'), None) or 'en'
        us = any('/rss/stock' in (c.get('domain') or '') and GNW_US.match((c.text or '').strip()) for c in it.findall('category'))
        if us and lang.strip().lower() == 'en' and not GNW_SOL.search(it.findtext('title') or ''):
            age = (now - email.utils.parsedate_to_datetime(it.findtext('pubDate')).replace(tzinfo=dt.timezone.utc)).total_seconds() / 60
            n += hi_min <= age <= lo_min
    return n


def latency():
    """Publish -> ingest delay per feed over the last 2 h: mind news by source/vendor, EDGAR (filed_at -> first_seen_at),
    earnings announcements as desks read them (announced_at SEC acceptance -> ingested_at). Appends refdata/feed_latency.parquet."""
    if os.path.exists(MIND_DB_PAUSE): return {'latency/mind-db': (True, 'skipped: mind DB down (pause flag set by massive)')}
    rows = []
    r = subprocess.run(['timeout','-k','3','115','bash', '-c', '. /mnt/nas/data/code/mind/scripts/lib-mind-db.sh >/dev/null 2>&1; PGOPTIONS="-c statement_timeout=110s" mind_psql -At -F"|" -c "$0"', LAT_SQL],
                       capture_output=True, text=True, timeout=120)
    for ln in r.stdout.splitlines():
        f, n, p50, p90, mx = ln.split('|')
        rows.append((f, int(n), float(p50), float(p90), float(mx)))
    if r.returncode or not rows:
        et = pd.Timestamp.now(tz='America/New_York')  # no rows off-hours = nothing published (Sat 05:15-07:30 ET had none, 10-31)
        ok = not r.returncode and not (et.weekday() < 5 and 7 <= et.hour < 20)
        return {'latency/mind-db': (ok, 'latency query failed: %s' % (r.stderr or 'no rows')[:160] if not ok else 'no items in 2 h (off-hours)')}
    cut = pd.Timestamp.now(tz='UTC') - pd.Timedelta(hours=2)
    ea = pd.read_json(io.StringIO(subprocess.run(['tail', '-3000', TD + '/projects/earnings/data/announcements.jsonl'], capture_output=True,
                                     text=True).stdout or '{}'), lines=True)
    if len(ea) and 'ingested_at' in ea:
        ea = ea.assign(i=pd.to_datetime(ea.ingested_at, utc=True, format='ISO8601'), a=pd.to_datetime(ea.announced_at, utc=True, format='ISO8601'))
        ea = ea[(ea.i > cut) & ea.a.notna()]
        # EDGAR releases filings accepted after 17:30 ET at 06:00 ET the next business day: clock starts when it became public
        et = ea.a.dt.tz_convert('America/New_York')
        late = (et.dt.hour * 60 + et.dt.minute >= 1050) | (et.dt.weekday >= 5)
        nxt = (et.dt.tz_localize(None).dt.normalize() + pd.offsets.BDay(1) + pd.Timedelta(hours=6)).dt.tz_localize('America/New_York')
        pub = ea.a.where(~(late & (ea.get('announced_at_basis') == 'sec_acceptance')), nxt.dt.tz_convert('UTC'))
        s = (ea.i - pub).dt.total_seconds()
        s = s[(ea.i - ea.a) < pd.Timedelta(hours=12)]   # >12h after acceptance = a backlog flush (e.g. Fri-evening 6-Ks first pushed Mon 06:00, 11-02), not feed latency
        if len(s):
            rows.append(('earnings/announcements', len(s), s.median(), s.quantile(.9), s.max()))
    now = pd.Timestamp.now(tz='UTC').floor('min')
    d = pd.DataFrame(rows, columns=['feed', 'n', 'p50_s', 'p90_s', 'max_s']).assign(measured_at=now, window_h=2)
    old = pd.read_parquet(LAT_OUT) if os.path.exists(LAT_OUT) else None
    pd.concat([old, d]).to_parquet(LAT_OUT + '.part', index=False); os.replace(LAT_OUT + '.part', LAT_OUT)
    out = {}
    for f, n, p50, p90, mx in rows:
        lim = LAT_MAX.get(f)
        if lim:
            out['latency/' + f] = (bool(p50 <= lim or n < 5), 'p50 %.0fs p90 %.0fs max %.0fs n=%d (alarm p50>%ds)' % (p50, p90, mx, n, lim))
    # dropout: a watched feed with no rows in the window on a weekday 07:00-20:00 ET. 8-Ks stop at ~17:30 (none 18-21h
    # on 10-20..10-26), so the 2h window for them must END by 19:00; form4/other keep flowing to 22:00.
    et = pd.Timestamp.now(tz='America/New_York')
    if et.weekday() < 5 and 7 <= et.hour < 20:
        seen = {x[0] for x in rows}
        for f in LAT_MAX:
            if f == 'edgar/8-K' and not 9 <= et.hour < 19:
                continue
            if f.startswith('edgar/') and _fed_holiday(et.date()):  # SEC/EDGAR closed federal holidays (11-11 Veterans Day false FAIL)
                continue
            if f.startswith('edgar/') and et.hour < 9:  # EDGAR opens 06:00 and is quiet overnight: 11-03 the first Form 4 after 21:56 was 07:00:43
                continue
            if f.startswith('news/') and _news_quiet(et):
                continue
            if f == 'news/prnewswire/prnewswire-rss':  # mind keeps only releases printing an exchange ticker; quiet afternoons
                continue                                # legitimately go >2h with none (mind 10-30). Latency still checked when present.
            if f == 'earnings/announcements' and 600 <= et.hour * 60 + et.minute < 990:  # releases cluster pre-open/post-close; 11-09 10:49-13:05 ET had
                continue  # 0 matches; to 16:30 since the 16:00 run's 14-16 window precedes post-close prints (11-11 false FAIL); with the push healthy (mind). Latency still checked when present.
            if f not in seen and f == 'earnings/announcements':
                # mind 11-17: an empty window is only a fault if upstream had earnings. Breach only when our live 8-K capture shows an
                # item 2.02 accepted in the window (10 min grace) and the push wrote nothing. Evenings after EDGAR's 17:30 8-K close are quiet.
                try:
                    k = pd.read_parquet('/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_8k_live_v1.parquet', columns=['acceptance', 'items', 'tickers'])
                    a = pd.to_datetime(k.acceptance, utc=True); now = pd.Timestamp.now(tz='UTC')
                    up = int(((a >= now - pd.Timedelta(hours=2)) & (a <= now - pd.Timedelta(minutes=10)) & k['items'].astype(str).str.contains('2.02', regex=False)
                              & k.tickers.fillna('').astype(str).str.strip().ne('')).sum())  # no ticker = never in the push (Pacific Coast Oil Trust, 12-31 false FAIL)
                except Exception as e:
                    up = -1
                if up != 0:
                    out['latency/' + f] = (False, 'no items in the last 2 h but upstream had %s item-2.02 8-Ks: feed dropped?' % ('?' if up < 0 else up))
                continue
            if f not in seen and f == 'news/globenewswire/globenewswire-rss':
                # 2026-12-28 12:30: 2 h of European releases only, nothing for mind to keep. A fault only if the feed had one.
                try:
                    up = _gnw_upstream(urllib.request.urlopen(urllib.request.Request(GNW_URL, headers={'User-Agent': 'Mozilla/5.0'}), timeout=20).read(), dt.datetime.now(dt.timezone.utc))
                except Exception as e:
                    up = -1
                if up != 0:
                    out['latency/' + f] = (False, 'no items in the last 2 h but the feed had %s for a US listing: feed dropped?' % ('? (unreadable)' if up < 0 else up))
                continue
            if f not in seen:
                out['latency/' + f] = (False, 'no items in the last 2 h (weekday daytime): feed dropped?')
    return out


MC_SQL = """with v as (select id, first_seen_at, published_at from videos where first_seen_at > now()-interval '7 days'),
vc as (select tc.video_id, min(tc.created_at) ch, count(*) n, count(e.chunk_id) ne from transcript_chunks tc join v on v.id=tc.video_id
       left join chunk_embedding_2560 e on e.chunk_id=tc.id group by 1),
vl as (select c.video_id, min(c.extracted_at) cl from claims c join v on v.id=c.video_id group by 1),
s as (select p.id, p.captured_at, p.published_at, length(coalesce(p.body,'')) bl, (select min(created_at) from substack_post_embedding_2560 e where e.post_id=p.id) emb
      from substack_post p where p.captured_at > now()-interval '7 days'),
t as (select i.captured_at, i.posted_at, i.stance_extracted_at, i.stance_failed_at from tv_idea i
      where i.captured_at > now()-interval '7 days' and i.ingest_mode='live')
select 'youtube', count(*) filter (where v.first_seen_at>now()-interval '24h'), extract(epoch from now()-max(v.first_seen_at)),
  percentile_cont(.5) within group (order by extract(epoch from v.first_seen_at-v.published_at)) filter (where v.published_at>now()-interval '7 days'),
  count(*) filter (where v.first_seen_at<now()-interval '6h' and vc.video_id is null),
  count(*) filter (where v.first_seen_at<now()-interval '6h' and coalesce(vc.ne,0)<coalesce(vc.n,1)),
  percentile_cont(.5) within group (order by extract(epoch from vc.ch-v.first_seen_at)),
  count(vl.video_id)::float/greatest(count(*),1)
  from v left join vc on vc.video_id=v.id left join vl on vl.video_id=v.id
union all
select 'substack', count(*) filter (where captured_at>now()-interval '24h'), extract(epoch from now()-max(captured_at)),
  percentile_cont(.5) within group (order by extract(epoch from captured_at-published_at)) filter (where published_at>now()-interval '7 days'),
  0, count(*) filter (where emb is null and bl>=200 and captured_at<now()-interval '6h'),
  percentile_cont(.5) within group (order by extract(epoch from emb-captured_at)), null from s
union all
select 'tradingview', count(*) filter (where captured_at>now()-interval '24h'), extract(epoch from now()-max(captured_at)),
  percentile_cont(.5) within group (order by extract(epoch from captured_at-posted_at)) filter (where posted_at>now()-interval '7 days'),
  count(*) filter (where stance_extracted_at is null and stance_failed_at is null and captured_at<now()-interval '6h'),
  count(*) filter (where stance_failed_at > now()-interval '24h'),
  percentile_cont(.5) within group (order by extract(epoch from stance_extracted_at-captured_at)), null from t"""
# per lane: (max seconds since newest item, max seconds publish->ingest p50, max backlog A, max backlog B, max seconds stage p50)
MC_MAX = {'youtube': (6 * 3600, 24 * 3600, 20, 20, 3600), 'substack': (36 * 3600, 6 * 3600, 0, 10, 6 * 3600),
          'tradingview': (2 * 3600, 12 * 3600, 50, 50, 2 * 3600)}  # 1h tripped 10-31 02:30 Sat on a 1.3h overnight weekend lull (473/24h)
MC_LBL = {'youtube': ('not transcribed/chunked >6h', 'chunks not embedded >6h', 'seen->chunked'),
          'substack': ('-', 'posts not embedded >6h', 'captured->embedded'),
          'tradingview': ('live ideas without stance >6h', 'stance failures 24h', 'captured->stance')}


def mind_content():
    """Ben #massive 2026-10-26 18:14: YouTube, Substack and TradingView ideas must be ingested, parsed and processed, with
    health and time taken watched. Stages: arrival (newest item, publish->ingest p50), parse backlog, embed/stance backlog,
    stage latency. Appends to refdata/feed_latency.parquet as feeds mind/<lane>/<metric>."""
    if os.path.exists(MIND_DB_PAUSE): return {'mind-content/db': (True, 'skipped: mind DB down (pause flag set by massive)')}
    r = subprocess.run(['timeout','-k','3','295','bash', '-c', '. /mnt/nas/data/code/mind/scripts/lib-mind-db.sh >/dev/null 2>&1; PGOPTIONS="-c statement_timeout=290s" mind_psql -At -F"|" -c "$0"', MC_SQL],
                       capture_output=True, text=True, timeout=300)
    if r.returncode or not r.stdout.strip():
        return {'mind-content/db': (False, 'query failed: %s' % (r.stderr or 'no rows')[:160])}
    out, rows = {}, []
    now = pd.Timestamp.now(tz='UTC').floor('min')
    f = lambda x: float(x) if x not in ('', None) else None
    for ln in r.stdout.splitlines():
        lane, n24, newest, pub, ba, bb, stage, cov = ln.split('|')
        n24, newest, pub, ba, bb, stage, cov = int(n24), f(newest), f(pub), int(ba), int(bb), f(stage), f(cov)
        mx = MC_MAX[lane]; lb = MC_LBL[lane]
        out['mind-content/%s/arrival' % lane] = (n24 > 0 and newest is not None and newest < mx[0],
                                                 '%d items 24h, newest %.1fh ago (max %.0fh)' % (n24, (newest or 1e9) / 3600, mx[0] / 3600))
        if pub is not None:
            out['mind-content/%s/publish_to_ingest' % lane] = (pub < mx[1], 'p50 %.1f min (max %.0f min)' % (pub / 60, mx[1] / 60))
        if lb[0] != '-':
            out['mind-content/%s/backlog_a' % lane] = (ba <= mx[2], '%s: %d (max %d)' % (lb[0], ba, mx[2]))
        out['mind-content/%s/backlog_b' % lane] = (bb <= mx[3], '%s: %d (max %d)' % (lb[1], bb, mx[3]))
        if stage is not None:
            out['mind-content/%s/stage' % lane] = (stage < mx[4], '%s p50 %.1f min (max %.0f min)' % (lb[2], stage / 60, mx[4] / 60))
        if cov is not None:
            out['mind-content/%s/claims_coverage' % lane] = (True, '%.0f%% of 7d videos have extracted claims (info)' % (cov * 100))
        for m, v in (('publish_to_ingest', pub), ('stage', stage)):
            if v is not None:
                rows.append(('mind/%s/%s' % (lane, m), n24, v, None, None))
        rows += [('mind/%s/backlog_a' % lane, ba, None, None, None), ('mind/%s/backlog_b' % lane, bb, None, None, None)]
    d = pd.DataFrame(rows, columns=['feed', 'n', 'p50_s', 'p90_s', 'max_s']).assign(measured_at=now, window_h=24)
    old = pd.read_parquet(LAT_OUT) if os.path.exists(LAT_OUT) else None
    pd.concat([old, d]).to_parquet(LAT_OUT + '.part', index=False); os.replace(LAT_OUT + '.part', LAT_OUT)
    return {k: (bool(o), dd) for k, (o, dd) in out.items()}


MF_OUT = REG + 'mind_feeds.json'
MF_SQL = """select json_agg(x) from (
select 'youtube' lane, s.name source, s.active, max(v.published_at) newest_published, max(v.first_seen_at) newest_ingested,
  count(v.id) filter (where v.first_seen_at>now()-interval '24h') new_24h, count(v.id) filter (where v.first_seen_at>now()-interval '7 days') new_7d,
  max(s.last_checked_at) last_polled, null::timestamptz last_ok
  from sources s left join videos v on v.source_id=s.id where s.kind ilike '%youtube%' group by s.name, s.active
union all
select 'substack', p.slug, p.active, max(sp.published_at), max(sp.captured_at), count(sp.id) filter (where sp.captured_at>now()-interval '24h'),
  count(sp.id) filter (where sp.captured_at>now()-interval '7 days'), max(p.last_polled_at), max(p.last_ok_at)
  from substack_publication p left join substack_post sp on sp.publication_id=p.id group by p.slug, p.active
union all
select 'tradingview', feed, true, max(posted_at), max(captured_at), count(*) filter (where captured_at>now()-interval '24h'),
  count(*), null, null from tv_idea where ingest_mode='live' and captured_at>now()-interval '7 days' group by feed) x"""


def mind_feeds():
    """Per-source freshness export for tradedesk's intake audit: data/registry/mind_feeds.json (mind DB is the source of truth
    for newest_available, so an upstream stop shows as lag, not as 'current'). Rewritten every sweep."""
    if os.path.exists(MIND_DB_PAUSE): return {'mind-feeds/export': (True, 'skipped: mind DB down (pause flag set by massive)')}
    r = subprocess.run(['timeout','-k','3','295','bash', '-c', '. /mnt/nas/data/code/mind/scripts/lib-mind-db.sh >/dev/null 2>&1; PGOPTIONS="-c statement_timeout=290s" mind_psql -At -c "$0"', MF_SQL],
                       capture_output=True, text=True, timeout=300)
    if r.returncode or not r.stdout.strip():
        return {'mind-feeds/export': (False, 'query failed: %s' % (r.stderr or 'no rows')[:160])}
    rows = json.loads(r.stdout)
    json.dump({'generated': time.strftime('%Y-%m-%dT%H:%M:%S%z'), 'source': 'mind DB via watchdog.py mind_feeds()',
               'fields': 'newest_published = publisher time of newest item; newest_ingested = when mind stored it; last_polled/last_ok = poller',
               'feeds': rows}, open(MF_OUT + '.part', 'w'), indent=1)
    os.replace(MF_OUT + '.part', MF_OUT)
    return {'mind-feeds/export': (True, '%d sources written' % len(rows))}



def _open_day_hours(now, hours):
    """Of the last `hours` before `now` (ET), how many fell on days that are neither weekend nor a weekday market holiday."""
    t, start, n = now.replace(tzinfo=None), now.replace(tzinfo=None) - dt.timedelta(hours=hours), 0.0
    while t > start:
        day = dt.datetime.combine((t - dt.timedelta(microseconds=1)).date(), dt.time()); lo = max(day, start); d = day.date()
        if d.weekday() < 5 and not (d not in SEC_CLOSED and _fed_holiday(d)): n += (t - lo).total_seconds() / 3600
        t = lo
    return n


def stance_flags():
    """Ben/tradedesk 2026-10-26: mind's /api/feeds/stance-flags (stance_flag table) per lane. The producer runs 20:00-07:59 ET
    only (shared GPU), so daytime lag up to ~13h is by schedule; alarm when a lane has had no flag for 36h."""
    if os.path.exists(MIND_DB_PAUSE): return {'stance-flags/db': (True, 'skipped: mind DB down (pause flag set by massive)')}
    q = "select lane, extract(epoch from now()-max(flagged_at)), count(*) filter (where flagged_at>now()-interval '24h') from stance_flag group by 1"
    r = subprocess.run(['timeout','-k','3','115','bash', '-c', '. /mnt/nas/data/code/mind/scripts/lib-mind-db.sh >/dev/null 2>&1; PGOPTIONS="-c statement_timeout=110s" mind_psql -At -F"|" -c "$0"', q],
                       capture_output=True, text=True, timeout=120)
    if r.returncode or not r.stdout.strip():
        return {'mind-flags/db': (False, 'query failed: %s' % (r.stderr or 'no rows')[:160])}
    out = {}
    # Weekends and weekday market holidays are flagless (news: 0 every Sat/Sun; Christmas Fri 2026-12-25: false FAIL Sun 20:00
    # and Mon 12:00, before the producer's 20:00 start), so the age counts open days only.
    now = dt.datetime.now(ET); lim = 36
    for ln in r.stdout.splitlines():
        lane, age, n24 = ln.split('|')
        if lane == 'x': continue  # mind 12-02 17:02Z: x lane thin (~7-12 posts/day), 0-flag days are real yield; credit ending
        h = float(age) / 3600; op = _open_day_hours(now, h)
        out['mind-flags/' + lane] = (op < lim, 'newest flag %.1fh ago (%.1fh on open days), %s in 24h (alarm >%dh on open days)' % (h, op, n24, lim))
    return out

PEAKS = '/mnt/nas/data/code/forks/mcp_polygon/.cache/k8s_peaks.tsv'


def peak_log(K, ns, j, cron, t):
    """11-16: keep each finished Job's PEAK_RSS_MB (printed by the cron_gen wrapper) before its 6h TTL deletes the logs.
    Columns: job, cronjob, finished, peak_mb ('' if the run printed none), request. Size mem requests from this file."""
    import subprocess
    n = j['metadata']['name']
    seen = set(l.split('\t')[0] for l in open(PEAKS)) if os.path.exists(PEAKS) else set()
    if n in seen: return
    try:
        lg = subprocess.run(K + ['-n', ns, 'logs', 'job/' + n, '--tail=5'], capture_output=True, text=True, timeout=30).stdout
    except Exception: return
    pk = [l.split()[1] for l in lg.splitlines() if l.startswith('PEAK_RSS_MB ')]
    req = (j['spec']['template']['spec']['containers'][0].get('resources', {}).get('requests', {}) or {}).get('memory', '')
    with open(PEAKS, 'a') as f: f.write('\t'.join([n, cron, t, pk[-1] if pk else '', req]) + '\n')


def k8s_jobs():
    """massive-owned k8s work (label owner=massive, ns default + massive): FAIL when a CronJob's LATEST finished Job failed (recovers when a
    later run succeeds), or a standalone Job failed in the last 7 days. quantum-navigator 11-14: massive-spread-oc-daily failed 3 runs unseen."""
    import subprocess, datetime as dt
    K = ['kubectl', '--kubeconfig=/mnt/nas/data/code/server_admin/k8s-credentials/clusters/barn-cluster.yaml']
    out, latest = {}, {}
    for ns in ('default', 'massive'):
        js = json.loads(subprocess.run(K + ['-n', ns, 'get', 'jobs', '-l', 'owner=massive', '-o', 'json'], capture_output=True, text=True, timeout=60, check=True).stdout)['items']
        for j in js:
            c = {x['type']: x for x in j.get('status', {}).get('conditions', []) if x.get('status') == 'True'}
            if 'Failed' not in c and 'Complete' not in c: continue
            t = (c.get('Failed') or c.get('Complete'))['lastTransitionTime']; own = [o['name'] for o in j['metadata'].get('ownerReferences', []) if o['kind'] == 'CronJob']
            key = 'k8sjob/%s/%s' % (ns, own[0] if own else j['metadata']['name'])
            peak_log(K, ns, j, own[0] if own else '', t)
            if own:
                if key not in latest or t > latest[key][0]: latest[key] = (t, j['metadata']['name'], 'Failed' in c, (c.get('Failed') or {}).get('reason', ''))
            elif 'Failed' in c and dt.datetime.fromisoformat(t.replace('Z', '+00:00')) > dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=7):
                out[key] = (False, 'Job failed %s (%s); kubectl -n %s logs job/%s' % (t, c['Failed'].get('reason', ''), ns, j['metadata']['name']))
    for key, (t, name, failed, why) in latest.items():
        out[key] = (not failed, 'latest run %s %s %s' % (name, 'FAILED' if failed else 'ok', t + (' (' + why + ')' if failed else '')))
    return out


def sweep():
    res = {}
    for f in (apis, rest_proxy, intake, bellwether, mind, quantum_data, registry, uncaptured_inputs, latency, mind_content, mind_feeds, stance_flags, k8s_jobs):
        res.update(chk(f))
    return res


def desks():
    c = get(ATC + '/conversations?seat=tradedesk')['registries'][0]['conversations']
    return {x['label']: x.get('wire_id') for x in c if x.get('wire_id') and not x.get('ended_at')}


PROJ_LABEL = {'pm-breakout': 'predict', 'tradingview-ideas': 'tradingview', 'dojo-ideas': 'dojo', 'finlit-papers': 'finlit'}   # project dir -> desk label where they differ


def usage():
    cat = json.load(open(REG + 'catalog.json'))['datasets']
    pats = {}
    for e in cat:
        b = os.path.basename(str(e.get('path') or '').rstrip('/*'))
        for p in {e['name'], os.path.splitext(b)[0]}:
            if p and len(p) >= 8 and '*' not in p and '<' not in p:
                pats.setdefault(p, set()).add(e['name'])
    pf = '/tmp/claude-1000/wd_pats.txt'
    os.makedirs('/tmp/claude-1000', exist_ok=True)
    open(pf, 'w').write('\n'.join(sorted(pats)))
    r = subprocess.run(['git', '-C', TD, 'grep', '-o', '-I', '-F', '-f', pf, '--', 'projects/*.py', 'projects/*.yaml',
                        'projects/*.yml', 'projects/*.sh', 'projects/*.md', ':!projects/*/data/*', ':!projects/desk-manager/*'],
                       capture_output=True, text=True, timeout=600)
    os.remove(pf)
    wire = desks()
    used = {}
    for ln in r.stdout.splitlines():
        f, _, m = ln.partition(':')
        proj = f.split('/')[1] if f.startswith('projects/') else '-'
        for ds in pats.get(m, ()):
            u = used.setdefault(ds, {})
            u.setdefault(proj, set()).add(f)
    out = {}
    for ds, projs in sorted(used.items()):
        out[ds] = [{'project': p, 'thread': wire.get(PROJ_LABEL.get(p, p)), 'files': len(fs), 'example': sorted(fs)[0]}
                   for p, fs in sorted(projs.items())]
    json.dump({'generated': time.strftime('%Y-%m-%dT%H:%M:%S'), 'source': 'git grep of tradedesk projects code for catalog names',
               'datasets': out}, open(USAGE + '.part', 'w'), indent=1)
    os.replace(USAGE + '.part', USAGE)
    print('usage', len(out), 'datasets referenced by', len({p['project'] for v in out.values() for p in v}), 'projects')


def dm(text, to=('massive',)):
    body = {'to': list(to), 'from': 'massive-watchdog', 'subject': 'data watchdog', 'content': text}
    urllib.request.urlopen(urllib.request.Request(ATC + '/messages', json.dumps(body).encode(),
                                                  {'Content-Type': 'application/json'}), timeout=30)


LANE_STATE, REVOKED = REG + 'lane_state.json', REG + 'revoked.json'
INTEGRITY = re.compile(r'^dataset/(.+)/(restated|writer_lag)$')


def lane_state(res):
    """data/registry/lane_state.json: lanes whose integrity check (restated, writer_lag) FAILs now, read by the replay doors on every
    request whatever gen a run pinned (quantum-reviewer 11-27: pinning freezes the entries, not their validity). A restated FAIL is
    sticky: it stays until removed from the file by hand on a reviewer receipt, because the passing diff after it does not undo it.
    Revocations by reviewer receipt live in revoked.json (hand-kept, committed); the doors read both."""
    prev = {}
    try:
        prev = json.load(open(LANE_STATE)).get('failed', {})
    except (OSError, ValueError):
        pass
    failed = {n: v for n, v in prev.items() if v.get('sticky')}
    for k, (o, d) in res.items():
        m = INTEGRITY.match(k)
        if not m or o:
            continue
        names = ['regime_label_' + x for x in REGIME_V2] if m.group(1) == 'regime_label_v2' else [m.group(1)]
        for n in names:
            failed.setdefault(n, {'since': time.strftime('%Y-%m-%dT%H:%M:%S%z'), 'check': k, 'detail': d[:200], 'sticky': m.group(2) == 'restated'})
    tmp = LANE_STATE + '.part'
    json.dump({'generated': time.strftime('%Y-%m-%dT%H:%M:%S%z'), 'failed': failed}, open(tmp, 'w'), indent=1)
    os.replace(tmp, LANE_STATE)
    return failed


CONFIRM = ('latency/',)   # self-clearing feed-latency spikes: DM only when the 2nd sweep running still fails


def decide(st, bad, now):
    """-> (new, recovered, undetermined, next_state). st holds the failures already DMed (key -> since) plus '_pend' (passing
    sweeps since, 2 needed to clear) and '_seen' (CONFIRM keys failing once, not yet DMed). A probe error is undetermined: it
    neither alerts nor clears, and the run exits 2."""
    st = dict(st); pend = st.pop('_pend', {}); seen = st.pop('_seen', {})
    unk = {k for k, d in bad.items() if str(d).startswith('probe error')}
    fail = {k: d for k, d in bad.items() if k not in unk}
    new = {k: d for k, d in fail.items() if k not in st and (not k.startswith(CONFIRM) or k in seen)}
    seen = {k: 1 for k in fail if k not in st and k not in new}
    rec = [k for k in st if k not in fail and k not in unk and pend.get(k, 0) >= 1]
    pend = {k: pend.get(k, 0) + 1 for k in st if k not in fail and k not in unk and k not in rec}
    nxt = {**{k: v for k, v in st.items() if k not in rec}, **{k: now for k in new}, '_pend': pend, '_seen': seen}
    return new, rec, unk, nxt


def keep_registry(src=ROOT + 'data/registry/', out=ROOT + '.cache/registry_bak/', keep=60):
    """external.json, meta.json and catalog.json are never committed (public origin), so a checkout reset would lose them:
    copy each one that changed since its newest copy, keep the newest `keep`. Never raises: the sweep must still run."""
    for n in ('external', 'meta', 'catalog'):
        try:
            b = open(src + n + '.json', 'rb').read(); json.loads(b)   # a half-written file is not kept
            old = sorted(glob.glob(out + n + '.2*.json'))
            if old and open(old[-1], 'rb').read() == b: continue
            os.makedirs(out, exist_ok=True)
            f = out + n + time.strftime('.%Y%m%dT%H%M%S.json')
            open(f + '.part', 'wb').write(b); os.replace(f + '.part', f)
            for o in old[:max(0, len(old) + 1 - keep)]: os.remove(o)
        except Exception as e:
            print('keep_registry', n, repr(e)[:200])


if __name__ == '__main__':
    mode = (sys.argv[1:] or ['sweep'])[0]
    if mode == 'usage':
        usage(); sys.exit()
    if mode != 'report': keep_registry()
    res = sweep()
    now = time.strftime('%Y-%m-%dT%H:%M:%S')
    doc = {'generated': now, 'checks': {k: {'ok': o, 'detail': d} for k, (o, d) in sorted(res.items())}}
    for f in [STATUS] + ([S6CACHE + 'watchdog_status.json'] if os.path.isdir(S6CACHE) else []):
        json.dump(doc, open(f + '.part', 'w'), indent=1); os.replace(f + '.part', f)
    lane_state(res)
    bad = {k: d for k, (o, d) in res.items() if not o}
    if mode == 'report':
        print(now, len(res), 'checks,', len(bad), 'failing'); [print(' ', k, '|', d) for k, d in sorted(bad.items())]; sys.exit()
    st = json.load(open(STATE)) if os.path.exists(STATE) else {}
    new, rec, unk, st2 = decide(st, bad, now)
    u = json.load(open(USAGE))['datasets'] if os.path.exists(USAGE) else {}
    if new:   # DM only on a NEW actionable failure; recoveries and "could not determine" are silent (agents ASSIGN 12-02 13:17Z)
        lines = ['FAIL %s | %s%s' % (k, d, (' | used by ' + ', '.join('%s(%s)' % (x['project'], x['thread']) for x in u.get(k[8:], [])))
                                     if k.startswith('dataset/') and u.get(k[8:]) else '') for k, d in sorted(new.items())]
        dm('Data watchdog (%d checks, %d failing). Fix or DM the source seat; tell desks that use a failing dataset.\n%s'
           % (len(res), len(bad) - len(unk), '\n'.join(lines)[:3500]))
        dl = [l for l in lines if l.split(' ', 2)[1].startswith('dataset/')]   # registry age/cadence faults also go to quantum-data (navigator 11-15 02:23)
        if dl: dm('Registry watchdog: dataset age vs registered cadence.\n' + '\n'.join(dl)[:3500], to=('quantum-data',))
    json.dump(st2, open(STATE, 'w'))
    print(now, len(res), 'checks', len(bad) - len(unk), 'failing', len(new), 'new', len(rec), 'recovered (silent)', len(unk), 'undetermined')
    if unk:
        print('UNDETERMINED', ', '.join(sorted(unk))); sys.exit(2)
