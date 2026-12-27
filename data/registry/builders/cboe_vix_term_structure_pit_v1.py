"""cboe_vix_term_structure_pit_v1: Cboe's VIX futures term structure, point in time (quantum-navigator af4ff16c, plan:P20).
A view over refdata/cboe_vix_term_structure.parquet (builders/cboe_options_stats.py, append-only, unchanged; other seats read it directly).
Key (tradeDate, expiration, available_at); read the newest available_at <= t per (tradeDate, expiration).
Posting rule: 08:35 America/New_York on the calendar day after tradeDate, the rule of vx_futures_daily_pit_v1 (Cboe posts a day's settles
01:06-03:20 ET the next day, measured by quantum-reviewer 8fc0db50).
  captured  a row we captured live: available_at = the later of the posting rule and captured_at.
  backfill  the first run (2026-10-17) fetched all of history. Each of its rows gives two: the prices at the posting rule with openInterest
            null, and the full row at captured_at. We hold only Cboe's final open interest for those days, and it changes after the first posting
            on most contract-days (267 of 426 captured ones).
vixSpot and premiumToSpotPct before 2026-10-17 are final values too (changed on 2 of 48 captured days, at most 0.18 VIX points).
Run after cboe_options_stats.py: python3 cboe_vix_term_structure_pit_v1.py"""
import os, pandas as pd
R = os.environ.get('VIX_PIT_REF', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/')
K = ['tradeDate', 'expiration']; OUT = R + 'cboe_vix_term_structure_pit_v1.parquet'


def build(d):
    d = d.drop(columns=['h', 'visible_at', 'available_at'])
    rule = (pd.to_datetime(d.tradeDate, format='ISO8601').dt.normalize() + pd.Timedelta(days=1, hours=8, minutes=35)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
    d['captured_at'] = d.captured_at.astype('datetime64[ns, UTC]'); d['openInterest'] = d.openInterest.astype('Int64'); rule = rule.astype('datetime64[ns, UTC]')
    full = d.assign(available_at=rule.where(rule >= d.captured_at, d.captured_at))
    p = d[d['backfill'] & (rule < d.captured_at)]
    p = p.assign(openInterest=pd.array([pd.NA] * len(p), dtype='Int64'), available_at=rule[p.index])
    o = pd.concat([p, full], ignore_index=True).sort_values(K + ['available_at', 'captured_at'], kind='stable')
    o['available_at'] += pd.to_timedelta(o.groupby(K + ['available_at']).cumcount(), unit='s')   # two captures before one 08:35: both kept, the later one second after
    return o.reset_index(drop=True)


if __name__ == '__main__':
    o = build(pd.read_parquet(R + 'cboe_vix_term_structure.parquet'))
    if os.path.exists(OUT):   # append-only: a stored row is never changed or lost
        k = K + ['available_at']; old = pd.read_parquet(OUT); m = old.merge(o, on=list(old.columns), how='left', indicator=True)
        if (n := int((m._merge == 'left_only').sum())): raise SystemExit(f'REFUSED: {n} stored rows changed or missing; the file is unchanged')
    o.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
    print('cboe_vix_term_structure_pit_v1 rows', len(o), o.tradeDate.min(), o.tradeDate.max(), 'backfill', int(o['backfill'].sum()), 'null OI', int(o.openInterest.isna().sum()))
