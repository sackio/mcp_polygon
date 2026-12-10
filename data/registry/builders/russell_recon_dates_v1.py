#!/usr/bin/env python3
"""russell_recon_dates_v1: Russell US indexes reconstitution dates as DATA (quantum-navigator ASSIGN 12-10 0e4bb79f, quantum-data/p1g4;
memo 8adf009b: a world fact out of tradedesk flows/src/book_russell_recon.py `recon(y)` = last Friday of June; plan:P20).
ONLY dates read on an FTSE Russell / LSEG schedule press release. recon_date = changes effective after the US close of that day;
known_at = the release day, stamped 23:59 ET (time of day not held). NOT "last Friday of June": 2023 was June 23 (June 30 was the
last Friday), so refdata/russell_recon_changes.parquet reconEffectiveDate (2023-06-30) is NOT used (quantum-reviewer 12-10).
Every recon from 2016 is covered (2016-2018 from the first Wayback capture of the undated ftserussell.com release); none before 2016.
APPEND-ONLY: stored rows must be an exact subset of the new derivation, else REFUSED.  Usage: russell_recon_dates_v1.py"""
import os, sys, pandas as pd
RD = os.environ.get('RECON_OUT_DIR') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
OUT = os.path.join(RD, 'russell_recon_dates_v1.parquet'); ET = 'America/New_York'
COLS = ['recon_date', 'cycle', 'rank_day', 'known_at', 'known_basis', 'source']
U = 'https://www.lseg.com/en/media-centre/press-releases/ftse-russell/'
# recon_date, cycle, rank_day, release day, release URL (each read 12-10)
PR = [('2019-06-28', 'june', '2019-05-10', '2019-03-01', U + '2019/ftse-russell-announces-2019-russell-us-indexes-reconstitution-schedule'),
      ('2020-06-26', 'june', '2020-05-08', '2020-03-03', U + '2020/ftse-russell-announces-2020-russell-us-indexes-reconstitution-schedule'),
      ('2022-06-24', 'june', '2022-05-06', '2022-03-02', U + '2022/ftse-russell-announces-2022-russell-us-indexes-reconstitution-schedule'),
      ('2023-06-23', 'june', '2023-04-28', '2023-03-01', U + '2023/ftse-russell-announces-2023-russell-us-indexes-reconstitution-schedule'),
      ('2026-06-26', 'june', None, '2026-03-02', U + '2026/russell-reconstitution-2026-schedule'),
      ('2026-12-11', 'december', '2026-10-30', '2026-09-01', U + '2026/ftse-russell-announces-december-2026-russell-us-indexes-reconstitution-schedule')]
W = 'https://web.archive.org/web/'
PR += [('2021-06-25', 'june', '2021-05-07', '2021-03-02', U + '2021/russell-us-indexes-adds-47-new-ipos-announces-schedule-33rd-annual-russell-reconstitution'),
       ('2024-06-28', 'june', '2024-04-30', '2024-03-01', U + '2024/russell-reconstitution-2024-schedule'),
       ('2025-06-27', 'june', '2025-04-30', '2025-03-03', U + '2025/ftse-russell-announces-2025-us-indexes-reconstitution-schedule')]
# release page carries no date: known_at = the first Wayback capture of the release (UTC), never earlier than publication
WB = [('2016-06-24', 'june', '2016-05-27', '2016-03-06T04:32:24Z', W + '20160306043224/http://www.ftserussell.com:80/files/press-releases/ftse-russell-announces-schedule-annual-russell-indexes-reconstitution'),
      ('2017-06-23', 'june', '2017-05-12', '2017-06-10T00:44:55Z', W + '20170610004455/http://www.ftserussell.com:80/files/press-releases/ftse-russell-announces-schedule-annual-russell-us-index-reconstitution'),
      ('2018-06-22', 'june', '2018-05-11', '2018-03-09T00:01:27Z', W + '20180309000127/http://www.ftserussell.com/files/press-releases/ftse-russell-announces-2018-russell-us-indexes-reconstitution-schedule')]
rows = [dict(recon_date=d, cycle=c, rank_day=rk, known_at=pd.Timestamp(p + ' 23:59', tz=ET).tz_convert('UTC'),
             known_basis='schedule press release day, 23:59 ET', source=u) for d, c, rk, p, u in PR]
rows += [dict(recon_date=d, cycle=c, rank_day=rk, known_at=pd.Timestamp(w), known_basis='first Wayback capture of the schedule release (page undated)', source=u) for d, c, rk, w, u in WB]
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
