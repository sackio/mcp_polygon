#!/usr/bin/env python3
"""russell_recon_dates_v1: Russell US indexes reconstitution dates as DATA (quantum-navigator ASSIGN 12-10 0e4bb79f, quantum-data/p1g4;
memo 8adf009b: a world fact out of tradedesk flows/src/book_russell_recon.py `recon(y)` = last Friday of June; plan:P20).
One row per (recon_date, known_at): recon_date = changes effective after the US close of that day; known_at = the EARLIEST
publication we hold evidence for (never earlier, so never lookahead; often later than the true schedule announcement):
  * June 2016..2025: the first FTSE Russell recon list publication carrying that effective date (refdata/russell_recon_changes.parquet
    publishedAt, list date after the US close; Wayback-captured ftserussell.com/lseg.com files), so the earliest list, not the schedule.
  * June 2026: LSEG press release 2026-03-02 "Russell reconstitution 2026 schedule".
  * December 2026 (first semi-annual): LSEG press release 2026-09-01 "FTSE Russell announces December 2026 Russell US indexes
    reconstitution schedule": rank day 2026-10-30, preliminary lists 2026-11-13, effective after close 2026-12-11.
A press-release day is stamped 23:59 ET of that day (time of day not held). Before 2016 the store has no row (schedule source not held).
APPEND-ONLY: stored rows must be an exact subset of the new derivation, else REFUSED.  Usage: russell_recon_dates_v1.py"""
import os, sys, pandas as pd
RD = os.environ.get('RECON_OUT_DIR') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
SRC = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/russell_recon_changes.parquet'
OUT = os.path.join(RD, 'russell_recon_dates_v1.parquet'); ET = 'America/New_York'
COLS = ['recon_date', 'cycle', 'rank_day', 'known_at', 'known_basis', 'source']
PR = [('2026-06-26', 'june', None, '2026-03-02', 'https://lseg.com/en/media-centre/press-releases/ftse-russell/2026/russell-reconstitution-2026-schedule'),
      ('2026-12-11', 'december', '2026-10-30', '2026-09-01', 'https://www.lseg.com/en/media-centre/press-releases/ftse-russell/2026/ftse-russell-announces-december-2026-russell-us-indexes-reconstitution-schedule')]
x = pd.read_parquet(SRC); x = x[x.reconEffectiveDate.astype(str) < '2026-01-01']
g = x.sort_values('publishedAt').groupby('reconEffectiveDate').first().reset_index()
rows = [dict(recon_date=str(r.reconEffectiveDate)[:10], cycle='june', rank_day=None, known_at=pd.Timestamp(r.publishedAt).tz_convert('UTC'),
             known_basis='first recon list publication held (' + str(r.available_at_basis) + ')', source=str(r.sourceUrl)) for r in g.itertuples()]
rows += [dict(recon_date=d, cycle=c, rank_day=rk, known_at=pd.Timestamp(p + ' 23:59', tz=ET).tz_convert('UTC'),
              known_basis='schedule press release day, 23:59 ET', source=u) for d, c, rk, p, u in PR]
new = pd.DataFrame(rows, columns=COLS); new['known_at'] = new.known_at.astype('datetime64[us, UTC]')
assert (pd.to_datetime(new.recon_date).dt.weekday == 4).all(), 'recon_date not a Friday'
assert (new.known_at < pd.to_datetime(new.recon_date).dt.tz_localize(ET).dt.tz_convert('UTC') + pd.Timedelta('1D')).all()
k = ['recon_date', 'known_at']
if os.path.exists(OUT):
    old = pd.read_parquet(OUT)[COLS]
    m = old.merge(new, on=k, how='left', suffixes=('_o', ''), indicator=True)
    if (m._merge != 'both').any(): sys.exit(f'REFUSED: {int((m._merge != "both").sum())} stored rows not in the new derivation')
new = new.sort_values(k).reset_index(drop=True)
new.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print(new[['recon_date', 'cycle', 'rank_day', 'known_at']].to_string()); print('russell_recon_dates rows', len(new))
