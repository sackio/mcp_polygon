#!/usr/bin/env python3
"""options_oi_underlying_daily_v1: daily options open interest summed per underlying -> data/refdata/options_oi_underlying_daily_v1.parquet.
Columns: date, underlying, call_oi, put_oi, total_oi, n_contracts, n_contracts_oi (contracts with OI > 0), source, available_at.
date D = the day the figure was public: OCC overnight OI from the close of session D-1, available_at = D 08:00 ET.

Sources (rebuilt 2026-11-21 after the REST endpoint proved incomplete):
  av       Alpha Vantage HISTORICAL_OPTIONS daily file D (av_historical_options_daily), 2019-01-02..2026-11-19, PIT top-500
           underlyings, no index options. Its open_interest is the prior-day OCC figure: per-underlying sums equal our 08:00 ET
           snapshot captured on D (options_oi_snapshot_v1, oi_session D-1) on 464/496 underlyings for D=2026-11-18 (measured).
  snapshot options_oi_snapshot_v1 file captured on D (top-500 + I:SPX I:NDX I:RUT I:VIX), 2026-11-10 onward. Wins where both exist.
           Chains listed in <D>.incomplete.json beside the capture are dropped (absent = unknown), never summed partial.
  ⛔ NOT REST /options/v1/open-interest: measured 11-21 it silently drops or truncates whole chains (SPY absent on 30-60% of days
  from 2025, QQQ/SPX likewise; 11-20 returned 291 underlyings), deterministic on re-fetch.
Append-only, first write kept (revisions class versioned; quantum-reviewer 11-28): a (date, underlying) row already in the file is
never rewritten. A date is aggregated once, when its capture (or AV file) first appears; a chain dropped as incomplete then may be
added by a later run as a new key stamped with that run's time. available_at = max(D 08:00 ET, capture file mtime) for snapshot rows
(captures land 08:01-08:35 ET, measured 11-10..11-27), D 08:00 ET for av rows. Last line starts 'options_oi_underlying_daily'."""
import os, glob, json, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/'
OUT = R + 'data/refdata/options_oi_underlying_daily_v1.parquet'
AV = '/mnt/overflow/massive/av_historical_options/daily/*/*.parquet'
SN = '/mnt/overflow/massive/options_oi_snapshot/*/*.parquet'


def agg(df, u, d, src, landed=None):
    df = df.rename(columns={u: 'underlying'})
    oi = df.open_interest.fillna(0).astype('int64')
    g = df.assign(open_interest=oi, c=oi.where(df.type == 'call', 0), p=oi.where(df.type == 'put', 0), nz=(oi > 0)).groupby('underlying')
    o = pd.DataFrame({'call_oi': g.c.sum(), 'put_oi': g.p.sum(), 'total_oi': g.open_interest.sum(), 'n_contracts': g.size(),
                      'n_contracts_oi': g.nz.sum().astype('int64')}).reset_index()
    o.insert(0, 'date', d); o['source'] = src
    t = pd.Timestamp(d + ' 08:00', tz='America/New_York').tz_convert('UTC')
    o['available_at'] = max(t, landed) if landed is not None else t
    return o


def landed(f):
    return pd.Timestamp(os.path.getmtime(f), unit='s', tz='UTC').floor('s')


def main(restamp=False):
    old = pd.read_parquet(OUT) if os.path.exists(OUT) else None
    keys = set(zip(old.date, old.underlying)) if old is not None else set()
    have = set(old.date) if old is not None else set()
    av = {os.path.basename(f)[:10]: f for f in glob.glob(AV)}
    sn = {os.path.basename(f)[:10]: f for f in glob.glob(SN)}
    now = pd.Timestamp.now(tz='UTC').floor('s')
    parts, refused = [], []
    for d in sorted(set(av) | set(sn)):
        if d in sn:
            sc = sn[d][:-len('.parquet')] + '.incomplete.json'   # chains the capture failed to pull whole: dropped, never summed partial
            bad = json.load(open(sc))['incomplete'] if os.path.exists(sc) else []
            if d in have and not bad and not restamp: continue   # nothing could be missing from a whole capture already aggregated
            s = pd.read_parquet(sn[d], columns=['underlying', 'type', 'open_interest'])
            if bad: refused.append((d, len(bad)))
            x = agg(s[~s.underlying.isin(bad)], 'underlying', d, 'snapshot', landed(sn[d]))
        elif d not in have:
            a = pd.read_parquet(av[d], columns=['symbol', 'type', 'open_interest'])
            if a.symbol.nunique() < 400: refused.append((d, 'av_partial_%d' % a.symbol.nunique())); continue   # 2026-10-27: 9 symbols
            x = agg(a, 'symbol', d, 'av')
        else:
            continue
        if restamp and old is not None:   # one-off (11-28, before first publish): stored snapshot rows take their capture's landing time
            m = (old.date == d) & (old.source == 'snapshot')
            old.loc[m, 'available_at'] = x.available_at.iloc[0]
        new = x[[k not in keys for k in zip(x.date, x.underlying)]].copy()
        if d in have: new['available_at'] = new.available_at.where(new.available_at > now, now)   # late key on an existing date: lands now
        if len(new): parts.append(new)
    frame = pd.concat(([old] if old is not None else []) + parts, ignore_index=True)
    assert not frame.duplicated(['date', 'underlying']).any()
    frame.sort_values(['date', 'underlying']).to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
    print(f'options_oi_underlying_daily {len(frame)} rows {frame.date.nunique()} days {frame.date.min()}..{frame.date.max()} '
          f'by_source {frame.groupby("source").date.nunique().to_dict()} new_parts {len(parts)} dropped_incomplete_chains {refused}')


if __name__ == '__main__':
    import sys
    main(restamp='--restamp' in sys.argv)
