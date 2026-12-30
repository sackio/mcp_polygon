#!/usr/bin/env python3
"""levinv_etfs_splice_v1: ONE dataset id for levered/inverse ETP membership snapshots, for qf-library universe_def
exclude: [{"dataset": "levinv_etfs_splice_v1"}] (membership as of D = latest snapshot on or before D).
thread-quantum-navigator-5 ASSIGN 1d7b823c + 431ba9b0, quantum-navigator 4f96253f, quantum-reviewer c517fdc1, 12-20. plan:P20

  date <  CUT (2026-11-16): levinv_etfs_asof_v1 month-end snapshots (refdata parquet), each row visible at its signed
                            period close: month-end D -> the 1st of the next month 00:00 America/New_York (monthly period
                            stamping, quantum-reviewer 8189a6f + c517fdc1).
  date >= CUT:              levinv_etfs_pit, every version from its versions store, visible from when we held it (_known).
Out: date, ticker, name, type, active, class, is_etf, source, origin ('asof_v1' | 'pit'), available_at (UTC) = the row's
visible_at in its source, inputs_visible_at (= available_at: rows are copied, not computed). Key [date, ticker, available_at], latest_per [date, ticker]. Planted 2099 rows are dropped.
A snapshot date carries every member of that date; between snapshots a reader takes the latest one on or before D.
Usage: levinv_etfs_splice.py [--out PATH] [--asof-file PATH] [--pit-store DIR]"""
import argparse, os, sys
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _known

CUT = pd.Timestamp('2026-11-16')
HERE = os.path.dirname(os.path.abspath(__file__))
REFDATA = os.path.join(HERE, '..', '..', 'refdata')
COLS = ['date', 'ticker', 'name', 'type', 'active', 'class', 'is_etf', 'source']


def period_close_monthly(d):
    """Signed monthly period stamping (visible.py period_close 'monthly'): first instant of the next month, ET."""
    c = d.dt.to_period('M').dt.start_time + pd.offsets.MonthBegin(1)
    return c.dt.tz_localize('America/New_York').dt.tz_convert('UTC')


def build(asof_file, pit_store):
    a = pd.read_parquet(asof_file, columns=COLS)
    a = a[a.date < CUT].copy()
    a['date'] = pd.to_datetime(a.date).astype('datetime64[ns]')
    a['origin'] = 'asof_v1'
    a['available_at'] = period_close_monthly(a.date).astype('datetime64[ns, UTC]')
    p = _known.read(os.path.join(pit_store, 'versions.parquet'))   # visible_at = when we had the row, not its own stamp
    p['date'] = pd.to_datetime(p.date).astype('datetime64[ns]')
    p = p[(p.date >= CUT) & (p.date < pd.Timestamp('2099-01-01')) & (p.ticker != '__planted__')].copy()
    p['active'] = pd.array([True] * len(p), dtype='boolean')   # the pit lane holds active funds only
    p['origin'] = 'pit'
    p['available_at'] = pd.to_datetime(p.visible_at.astype('int64'), utc=True).astype('datetime64[ns, UTC]')
    p = p[COLS + ['origin', 'available_at']]
    o = pd.concat([a[COLS + ['origin', 'available_at']], p], ignore_index=True)
    for c in ('ticker', 'name', 'type', 'class', 'source', 'origin'):
        o[c] = o[c].astype('string')
    for c in ('active', 'is_etf'):
        o[c] = o[c].astype('boolean')
    o['inputs_visible_at'] = o.available_at   # copied rows: the input row's own visible_at (derived_asof contract)
    o = o.sort_values(['date', 'ticker', 'available_at'], kind='stable').reset_index(drop=True)
    assert not o.duplicated(['date', 'ticker', 'available_at']).any(), 'duplicate (date, ticker, available_at)'
    assert (o.available_at.dt.tz_convert('America/New_York').dt.normalize().dt.tz_localize(None) > o.date).all(), \
        'a row visible on or before its own snapshot date'
    return o


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--out', default=os.path.join(REFDATA, 'levinv_etfs_splice_v1.parquet'))
    ap.add_argument('--asof-file', default=os.path.join(REFDATA, 'levinv_etfs_asof_v1.parquet'))
    ap.add_argument('--pit-store', default='/mnt/db/quantum/qf-data/asof/levinv_etfs_pit')
    a = ap.parse_args()
    o = build(a.asof_file, a.pit_store)
    tmp = a.out + '.tmp%d' % os.getpid()
    o.to_parquet(tmp, index=False); os.replace(tmp, a.out)
    g = o.groupby('origin').agg(rows=('ticker', 'size'), first=('date', 'min'), last=('date', 'max'), dates=('date', 'nunique'))
    print(g.to_string(), file=sys.stderr); print(f'{len(o)} rows -> {os.path.abspath(a.out)}', file=sys.stderr)
