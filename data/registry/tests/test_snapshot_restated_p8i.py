"""Planted controls for watchdog.snapshot_restated / digest_restated on the four lanes quantum-reviewer signed at 382b103
(b9eb1cd3, massive/p8i plan:P18). Each mechanism must pass on clean history and FAIL on a planted restatement:
  append-only  earnings_calendar_pit_v1 / sec_13d_filings: any changed or dropped key FAILs; appended keys pass
  past-only    benzinga_earnings_schedule: a FUTURE event rewritten passes; a PAST event changed or dropped FAILs
  stamp        benzinga_ratings_full: a change that moves last_updated passes; a change with last_updated unchanged FAILs; a drop FAILs
  digest       stock_spread_daily_v2 (no captures): baseline passes, an appended date passes, a changed or dropped date FAILs
Synthetic files in a temp ROOT; the live registry is never touched. Run: python3 data/registry/tests/test_snapshot_restated_p8i.py"""
import importlib.util, os, sys, tempfile, time
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('wd', os.environ.get('WATCHDOG_PY', os.path.join(HERE, '..', 'watchdog.py')))
W = importlib.util.module_from_spec(spec); spec.loader.exec_module(W)
FAILS = []


def lane(root, n, caps, live):
    """caps: [(capture_at, df)], live: df -> writes _snapshots/<n>/ + refdata/<n>.parquet with distinct mtimes."""
    sd = root + 'data/refdata/_snapshots/%s/' % n; os.makedirs(sd, exist_ok=True)
    with open(sd + '_captures.tsv', 'w') as f:
        f.write('capture_at\tfile\tsha256\n')
        for i, (ca, d) in enumerate(caps):
            fn = '%02d.parquet' % i; d.to_parquet(sd + fn, index=False); f.write('%s\t%s\tx\n' % (ca, fn))
    p = root + 'data/refdata/%s.parquet' % n; live.to_parquet(p, index=False); t = time.time() + len(FAILS) + 1; os.utime(p, (t, t))


def run(root, lanes):
    W.ROOT = root; W.SNAP_LANES = lanes; W.SHA_PINS = {}; W.DIGEST_LANES = {}
    os.makedirs(root + '.cache', exist_ok=True)
    try: os.remove(root + '.cache/snapshot_restated.json')
    except OSError: pass
    return W.snapshot_restated()


def expect(name, res, key, ok):
    got = res[key][0]
    print('%-4s %-62s %s' % ('PASS' if got == ok else 'FAIL', name, res[key][1][:110]))
    if got != ok: FAILS.append(name)


def fresh():
    return tempfile.mkdtemp(prefix='p8i_') + '/'


# 1 append-only
K = ['ticker', 'report_date', 'session', 'time', 'available_at']
L = {'earnings_calendar_pit_v1': (K, None, None)}
a = pd.DataFrame({'ticker': ['A', 'B'], 'report_date': ['2026-11-03'] * 2, 'session': ['bmo'] * 2, 'time': ['06:00'] * 2,
                  'date_status': ['projected'] * 2, 'available_at': ['2026-10-21T03:52Z'] * 2})
b = pd.concat([a, a.iloc[[0]].assign(available_at='2026-10-26T19:30Z', date_status='confirmed')], ignore_index=True)
for nm, live, ok in (('append-only: appended version row passes', b, True),
                     ('append-only: planted value change FAILs', b.assign(date_status=['confirmed', 'projected', 'confirmed']), False),
                     ('append-only: planted dropped row FAILs', b.iloc[1:], False)):
    r = fresh(); lane(r, 'earnings_calendar_pit_v1', [('2026-11-15T02:00:00+00:00', a)], live)
    expect(nm, run(r, L), 'dataset/earnings_calendar_pit_v1/restated', ok)

# 2 past-only
L = {'benzinga_earnings_schedule': (['ticker', 'date'], None, None)}
a = pd.DataFrame({'ticker': ['A', 'B'], 'date': ['2026-11-20', '2026-12-20'], 'time': ['16:00', '16:00'], 'last_updated': ['x', 'x']})
CA = '2026-12-01T13:00:00+00:00'
for nm, live, ok in (('past-only: future event rewritten passes', a.assign(time=['16:00', '08:00'], last_updated=['x', 'y']), True),
                     ('past-only: future event dropped passes', a.iloc[[0]], True),
                     ('past-only: past event last_updated touch passes', a.assign(last_updated=['z', 'x']), True),
                     ('past-only: planted past event change FAILs', a.assign(time=['08:00', '16:00']), False),
                     ('past-only: planted past event drop FAILs', a.iloc[[1]], False)):
    r = fresh(); lane(r, 'benzinga_earnings_schedule', [(CA, a)], live)
    expect(nm, run(r, L), 'dataset/benzinga_earnings_schedule/restated', ok)

# 3 stamp
L = {'benzinga_ratings_full': (['benzinga_id'], None, None)}
a = pd.DataFrame({'benzinga_id': ['1', '2'], 'rating': ['Buy', 'Hold'], 'last_updated': ['2026-11-01T00:00Z', '2026-11-01T00:00Z']})
for nm, live, ok in (('stamp: change with new last_updated passes', a.assign(rating=['Sell', 'Hold'], last_updated=['2026-11-20T00:00Z', '2026-11-01T00:00Z']), True),
                     ('stamp: planted change with same last_updated FAILs', a.assign(rating=['Sell', 'Hold']), False),
                     ('stamp: planted drop FAILs', a.iloc[[1]], False)):
    r = fresh(); lane(r, 'benzinga_ratings_full', [('2026-11-15T02:00:00+00:00', a)], live)
    expect(nm, run(r, L), 'dataset/benzinga_ratings_full/restated', ok)

# 4 digest
r = fresh(); os.makedirs(r + 'data/refdata', exist_ok=True); os.makedirs(r + '.cache', exist_ok=True)
W.ROOT = r; W.DIGEST_LANES = {'stock_spread_daily_v2': ('date',)}
p = r + 'data/refdata/stock_spread_daily_v2.parquet'
a = pd.DataFrame({'ticker': ['A', 'B', 'A'], 'date': pd.to_datetime(['2026-12-01', '2026-12-01', '2026-12-02']), 'tw_half_spread_bps': [1.0, 2.0, 3.0]})
k = 'dataset/stock_spread_daily_v2/restated'
for i, (nm, d, ok) in enumerate((('digest: baseline passes', a, True),
                                 ('digest: appended date passes', pd.concat([a, a.iloc[[2]].assign(date=pd.Timestamp('2026-12-03'))]), True),
                                 ('digest: same file, row order shuffled passes', pd.concat([a, a.iloc[[2]].assign(date=pd.Timestamp('2026-12-03'))]).iloc[::-1], True),
                                 ('digest: planted value change in an old date FAILs', pd.concat([a.assign(tw_half_spread_bps=[1.0, 2.5, 3.0]), a.iloc[[2]].assign(date=pd.Timestamp('2026-12-03'))]), False),
                                 ('digest: planted dropped date FAILs', a.iloc[[2]], False))):
    if 'FAILs' in nm:   # each planted case diffs against the clean digest of the step before it
        import json, shutil; shutil.copy(r + '.cache/digest_clean.json', r + '.cache/digest_stock_spread_daily_v2.json')
    d.to_parquet(p, index=False); t = time.time() + 10 * (i + 1); os.utime(p, (t, t))
    expect(nm, W.digest_restated(r), k, ok)
    if i == 2:
        import shutil; shutil.copy(r + '.cache/digest_stock_spread_daily_v2.json', r + '.cache/digest_clean.json')

print('RESULT', 'GREEN' if not FAILS else 'RED: %s' % FAILS)
sys.exit(1 if FAILS else 0)
