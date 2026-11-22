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
Incremental: re-aggregates only dates newer than the file's newest date, plus any date whose source file changed size. Last line starts
'options_oi_underlying_daily'."""
import os, glob, json, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/'
OUT = R + 'data/refdata/options_oi_underlying_daily_v1.parquet'
AV = '/mnt/overflow/massive/av_historical_options/daily/*/*.parquet'
SN = '/mnt/overflow/massive/options_oi_snapshot/*/*.parquet'


def agg(df, u, d, src):
    df = df.rename(columns={u: 'underlying'})
    oi = df.open_interest.fillna(0).astype('int64')
    g = df.assign(open_interest=oi, c=oi.where(df.type == 'call', 0), p=oi.where(df.type == 'put', 0), nz=(oi > 0)).groupby('underlying')
    o = pd.DataFrame({'call_oi': g.c.sum(), 'put_oi': g.p.sum(), 'total_oi': g.open_interest.sum(), 'n_contracts': g.size(),
                      'n_contracts_oi': g.nz.sum().astype('int64')}).reset_index()
    o.insert(0, 'date', d); o['source'] = src
    o['available_at'] = pd.Timestamp(d + ' 08:00', tz='America/New_York').tz_convert('UTC')
    return o


def main():
    old = pd.read_parquet(OUT) if os.path.exists(OUT) and 'source' in pd.read_parquet(OUT, columns=None).columns else None
    have = set(old.date) if old is not None else set()
    av = {os.path.basename(f)[:10]: f for f in glob.glob(AV)}
    sn = {os.path.basename(f)[:10]: f for f in glob.glob(SN)}
    parts, refused = [], []
    for d in sorted(set(av) | set(sn)):
        if d in have and d not in sn: continue
        if d in sn:
            s = pd.read_parquet(sn[d], columns=['underlying', 'type', 'open_interest'])
            sc = sn[d][:-len('.parquet')] + '.incomplete.json'   # chains the capture failed to pull whole: dropped, never summed partial
            bad = json.load(open(sc))['incomplete'] if os.path.exists(sc) else []
            if bad: refused.append((d, len(bad)))
            parts.append(agg(s[~s.underlying.isin(bad)], 'underlying', d, 'snapshot')); continue
        if d in av and d not in have:
            a = pd.read_parquet(av[d], columns=['symbol', 'type', 'open_interest'])
            if a.symbol.nunique() < 400: refused.append((d, 'av_partial_%d' % a.symbol.nunique())); continue   # 2026-10-27: 9 symbols
            parts.append(agg(a, 'symbol', d, 'av'))
    redone = {x.date.iloc[0] for x in parts if len(x)}
    if old is not None: old = old[~old.date.isin(redone)]   # a re-aggregated date replaces its old rows whole (else a dropped chain survives from the last run)
    frame = pd.concat(([old] if old is not None else []) + parts, ignore_index=True)
    frame['prio'] = (frame.source == 'snapshot').astype(int)
    frame = frame.sort_values(['date', 'underlying', 'prio']).drop_duplicates(['date', 'underlying'], keep='last').drop(columns='prio')
    # a date that has a snapshot keeps only snapshot rows (av-only names on that date would mix universes)
    snapd = set(frame.date[frame.source == 'snapshot'])
    frame = frame[~(frame.date.isin(snapd) & (frame.source == 'av'))]
    frame.sort_values(['date', 'underlying']).to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
    print(f'options_oi_underlying_daily {len(frame)} rows {frame.date.nunique()} days {frame.date.min()}..{frame.date.max()} '
          f'by_source {frame.groupby("source").date.nunique().to_dict()} new_parts {len(parts)} dropped_incomplete_chains {refused}')


if __name__ == '__main__':
    main()
