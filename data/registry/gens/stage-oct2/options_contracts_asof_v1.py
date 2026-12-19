#!/usr/bin/env python3
"""options_contracts_asof_v1: one consolidated file for the massive_rest_option_contracts versions store (quantum-data 12-10 e78a4f41,
plan:P20; build_versions reads a catalog path, not per-source rules). Key (ticker, as_of); visible_at set here, per row:
  CAPTURED  on-D captures refdata/options_contracts/_captures/as_of=<D>/underlying=<U>.parquet: visible_at = max(pulled_at,
            file mtime + 60 s) (file lands after its pulled_at; same floor rule as options OI, quantum-reviewer 62b54a5).
            Change-only per ticker: a capture row is kept when its contract fields differ from that ticker's previous kept
            capture (first sighting always kept). basis on_D_capture, tag REST-ASOF-CAPTURE-ON-D.
  MODELLED  vendor as_of backfill refdata/options_contracts/_backfill/shard=*/chunk-*.parquet, found=True only: visible_at =
            as_of 00:00 ET (quantum-navigator ruling (b) 1dfd7067). basis vendor_as_of_backfill, tag REST-ASOF-UNVERIFIED.
  MODELLED  deliverable change points refdata/options_contracts/_changepoints/shard=*/chunk-*.parquet (found=True): visible_at =
            as_of 00:00 ET, basis vendor_as_of_changepoint.
  MODELLED  12-01..12-03 rows from the OPRA tape, options_contracts/_tape/rows.parquet (builders/options_contracts_tape.py), their own
            visible_at rule, basis opra_tape_listed.
  Excluded: bare as_of=<D>/ dirs (modelled re-pulls, not captures); found=False backfill rows (HTTP 404).
--check: RED tests (no row visible before its own visible_at rule allows; no found=False row; no capture visible before its file).
Usage: options_contracts_asof_v1.py [--check]   OUT=<path> overrides the output. Last line starts 'contracts_asof'."""
import glob, json, os, sys
from concurrent.futures import ProcessPoolExecutor
# 12-10: a glob on the NAS can be up to 600 s stale on a node (acdirmax), and a short listing silently dropped ~660k rows.
# Inputs come from manifests read by exact path: _provenance.json per capture day (its underlyings), backfill chunks by index.
def cap_files(dd):
    pv = json.load(open(dd + '_provenance.json'))['underlyings']
    fs = [dd + f'underlying={u}.parquet' for u in pv]
    miss = [f for f in fs if not os.path.exists(f)]
    if miss: sys.exit(f'FAIL {dd}: {len(miss)} of {len(fs)} provenance files missing, e.g. {miss[:3]}')
    return fs
def bf_files():
    out = []
    for sh in range(int(os.environ.get('BF_SHARDS', '2'))):
        k = 0
        while os.path.exists(OC + f'_backfill/shard={sh}/chunk-{k:05d}.parquet'): out.append(OC + f'_backfill/shard={sh}/chunk-{k:05d}.parquet'); k += 1
    return out
import pandas as pd
R = os.environ.get('REFDATA', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/')
OC = R + 'options_contracts/'
OUT = os.environ.get('OUT') or R + 'options_contracts_asof_v1.parquet'
F = ['underlying_ticker', 'contract_type', 'expiration_date', 'strike_price', 'exercise_style', 'shares_per_contract', 'primary_exchange', 'cfi']
COLS = ['ticker', 'as_of'] + F + ['pulled_at', 'visible_at', 'stamp', 'basis', 'tag', 'event_at']
UTC = 'datetime64[us, UTC]'; PIT_FROM = '2026-11-30'   # the registry entry's pit_from
def event_at(as_of):   # the store's event_time: "last 1" per ticker takes the newest. as_of 00:00 ET, not before pit_from (the store serves
    # event_time >= pit_from; older rows tie there and the store then orders them by visible_at). pulled_at put a 12-10 backfill row
    # over a newer capture (38 contracts, quantum-reviewer 12-19)
    d = pd.to_datetime(as_of).clip(lower=pd.Timestamp(PIT_FROM)); return d.dt.tz_localize('America/New_York').dt.tz_convert('UTC').astype(UTC)
def last_wrong(d, col, t):   # tickers whose newest row visible at t in the store's order (col, then visible_at) is not their newest as_of
    v = d.loc[d.visible_at <= t, ['tk', 'aday', 'visible_at', col]]
    got = v.sort_values([col, 'visible_at'], kind='stable').drop_duplicates('tk', keep='last').set_index('tk').aday
    return int((got != v.groupby('tk').aday.max().reindex(got.index)).sum())
def norm(d):
    for c in F:
        if c not in d: d[c] = None
    d['shares_per_contract'] = pd.to_numeric(d.shares_per_contract, errors='coerce').astype('Int64')
    d['strike_price'] = pd.to_numeric(d.strike_price, errors='coerce').astype('float64')
    for c in ('underlying_ticker', 'contract_type', 'expiration_date', 'exercise_style', 'primary_exchange', 'cfi'): d[c] = d[c].astype('string')
    return d
if '--check' in sys.argv:
    d = pd.read_parquet(OUT)
    assert not d.duplicated(['ticker', 'as_of']).any(), 'duplicate key'
    m = d.stamp == 'MODELLED'; c = d.stamp == 'CAPTURED'
    m &= d.basis != 'opra_tape_listed'   # those rows: their own rule, options_contracts_tape.py --check
    exp = pd.to_datetime(d.as_of[m]).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
    assert (d.visible_at[m] == exp.astype(UTC)).all(), 'MODELLED visible_at != as_of 00:00 ET'
    assert (d.visible_at[c] >= pd.to_datetime(d.pulled_at[c], utc=True) + pd.Timedelta(seconds=60)).all(), 'capture visible before file floor'
    assert d.visible_at.notna().all() and d.shares_per_contract.notna().mean() > 0.99
    aday = pd.to_datetime(d.as_of); vis = d.visible_at
    for t in pd.date_range('2014-07-01', '2026-12-10', freq='97D', tz='UTC'):   # RED: as_of > t never visible at t
        assert (aday[vis <= t] <= t.tz_localize(None).normalize()).all(), t
    assert (d.event_at == event_at(d.as_of)).all(), 'event_at rule'
    now = pd.Timestamp.now(tz='UTC'); d['tk'] = pd.factorize(d.ticker)[0]; d['aday'] = aday
    for t in [pd.Timestamp(x, tz='UTC') for x in ('2026-12-02 15:00', '2026-12-04 20:00', '2026-12-09 20:00', '2026-12-11 20:00')] + [now]:
        n = last_wrong(d, 'event_at', t); assert n == 0, f'last 1 is not the newest as_of for {n} tickers at {t}'
    n = last_wrong(d, 'pulled_at', now); assert n >= 38, f'control: ordering by pulled_at must fail (got {n})'
    print('check PASS', len(d), d.stamp.value_counts().to_dict()); raise SystemExit(0)
def cap_read(fs):   # ~6,100 small files a day over NFS: the parse holds the GIL, so processes, not threads
    out = []
    for f in fs:
        x = pd.read_parquet(f); x = x[[c for c in x.columns if c in F + ['ticker', 'pulled_at']]]
        floor = pd.Timestamp(os.path.getmtime(f), unit='s', tz='UTC') + pd.Timedelta(seconds=60)
        x['visible_at'] = pd.concat([pd.to_datetime(x.pulled_at, utc=True), pd.Series(floor, index=x.index)], axis=1).max(axis=1)
        out.append(x)
    return pd.concat(out, ignore_index=True)
POOL = ProcessPoolExecutor(int(os.environ.get('READ_PROCS', '2')))
parts = []
# captures, day by day, change-only per ticker
prev = None; ncap = 0
for dd in [OC + f'_captures/{x}/' for x in sorted(os.listdir(OC + '_captures')) if x.startswith('as_of=') and os.path.exists(OC + f'_captures/{x}/_provenance.json')]:
    D = dd.rstrip('/').split('=')[-1]; day = []
    fs = cap_files(dd); day = list(POOL.map(cap_read, [fs[i:i + 200] for i in range(0, len(fs), 200)]))   # order kept
    if not day: continue
    x = norm(pd.concat(day, ignore_index=True)).drop_duplicates('ticker', keep='first'); ncap += len(x)
    x['as_of'] = D
    if prev is not None:
        j = x.merge(prev, on='ticker', how='left', suffixes=('', '_p'), indicator=True)
        same = (j._merge == 'both')
        for c in F: same &= (j[c].astype('string').fillna('\0') == j[c + '_p'].astype('string').fillna('\0'))
        keep = x[~same.values]
    else: keep = x
    parts.append(keep.assign(stamp='CAPTURED', basis='on_D_capture', tag='REST-ASOF-CAPTURE-ON-D'))
    prev = x[['ticker'] + F] if prev is None else pd.concat([prev[~prev.ticker.isin(x.ticker)], x[['ticker'] + F]], ignore_index=True)
POOL.shutdown()
# backfill, found only
b = pd.concat([pd.read_parquet(f) for f in bf_files()], ignore_index=True)
if len(b) != int(os.environ.get('BF_ROWS', '179418')): sys.exit(f'FAIL backfill rows {len(b)} != BF_ROWS')
b = norm(b[b.found])
b['visible_at'] = pd.to_datetime(b.as_of).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
parts.append(b.assign(stamp='MODELLED', basis='vendor_as_of_backfill', tag='REST-ASOF-UNVERIFIED'))
# deliverable change points after first_date (builders/options_contracts_changepoints.py; quantum-reviewer 12-10 note): MODELLED,
# visible_at = as_of 00:00 ET of the first day the vendor's as_of value differs. Manifest by chunk index, like the backfill.
cpf = []
for sh in range(int(os.environ.get('CP_SHARDS', '2'))):
    k = 0
    while os.path.exists(OC + f'_changepoints/shard={sh}/chunk-{k:05d}.parquet'): cpf.append(OC + f'_changepoints/shard={sh}/chunk-{k:05d}.parquet'); k += 1
if cpf:
    cp = pd.concat([pd.read_parquet(f) for f in cpf], ignore_index=True); cp = norm(cp[cp.found].copy())
    cp['visible_at'] = pd.to_datetime(cp.as_of).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
    parts.append(cp.assign(stamp='MODELLED', basis='vendor_as_of_changepoint', tag='REST-ASOF-UNVERIFIED'))
# 12-01..12-03 sizes for contracts the OPRA tape shows trading (builders/options_contracts_tape.py; signed quantum-reviewer@2b24f6f, gen
# a29ed382a0b6). Last, so a capture or backfill row with the same key wins. The signature covers these exact tape rows: a rebuilt
# _tape/rows.parquet goes back to the reviewer first.
tf = OC + '_tape/rows.parquet'; import hashlib
if hashlib.sha256(open(tf, 'rb').read()).hexdigest() != '7584b885d1cd041c397cbffc235d623d5139788891b68bc25ab8d64f6964c0c9': sys.exit(f'FAIL {tf} is not the signed file')
tp = norm(pd.read_parquet(tf)); tp['visible_at'] = pd.to_datetime(tp.visible_at, utc=True); parts.append(tp)
o = pd.concat(parts, ignore_index=True)
o['pulled_at'] = pd.to_datetime(o.pulled_at, utc=True).astype(UTC); o['visible_at'] = pd.to_datetime(o.visible_at, utc=True).astype(UTC)
o['event_at'] = event_at(o.as_of)
o = o[COLS].drop_duplicates(['ticker', 'as_of'], keep='first').sort_values(['ticker', 'as_of']).reset_index(drop=True)
o.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('contracts_asof', len(o), o.stamp.value_counts().to_dict(), 'captures read', ncap, 'out', OUT, flush=True)
