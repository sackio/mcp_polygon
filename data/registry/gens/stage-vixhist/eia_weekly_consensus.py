"""apis eia-weekly-consensus (EIA weekly storage/inventory actuals + street consensus, forward-recorded from 2026-10-26) ->
refdata/eia_weekly_consensus.parquet. One row per series+weekEnding, LATEST state (consensus and actual fill in over the
week); the record carries its own PIT stamps: consensusFirstSeenAt/consensusLastSeenAt (when apis saw the consensus) and
releaseAt (EIA release). available_at = releaseAt for the actual (no releaseAt: the Friday 17:00 ET after the week, modelled, for rows first held by 2026-12-07; else our first capture); use consensusFirstSeenAt for the consensus. Rows before
2026-10-26 carry actuals only (no consensus). Every capture is also kept in the _snapshots sibling.
"""
import os, pandas as pd, _apis_util as u

R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
OUT, SNAP = R + 'eia_weekly_consensus.parquet', R + 'eia_weekly_consensus_snapshots.parquet'
j = u.call('eia-weekly-consensus', {'maxItems': 100000})
if not j:
    raise SystemExit('gateway call failed')
d = pd.DataFrame(j['items'])
for c in ['releaseAt', 'consensusFirstSeenAt', 'consensusLastSeenAt']:
    d[c] = pd.to_datetime(d[c], utc=True, errors='coerce')
d['available_at'] = d.releaseAt
d['captured_at'] = pd.Timestamp.now(tz='UTC').floor('s')
K, C = ['series', 'weekEnding'], [c for c in d.columns if c != 'captured_at']
old = pd.read_parquet(SNAP) if os.path.exists(SNAP) else d.iloc[:0]
last = old.sort_values('captured_at', kind='mergesort').drop_duplicates(K, keep='last')
new = pd.concat([last.assign(_o=1), d.assign(_o=0)], ignore_index=True).drop_duplicates(C, keep='first')   # d's rows that differ from the key's latest
new = new[new._o == 0].drop(columns='_o')
snap = pd.concat([old, new], ignore_index=True)
# OUT = the latest state. captured_at = the capture that FIRST held the row as it now reads (not this run: a new value every run made every row
# a new version in the store). A row with no release time (the source gives none before 2026-10-26) is known from that same capture: left null,
# the store stamped it at its NEWEST capture, so 2,325 rows moved later on every one (quantum-data 12-26, plan:P20).
cur = snap.sort_values('captured_at', kind='mergesort').drop_duplicates(K, keep='last')
x = d.drop(columns='captured_at').merge(cur[K + ['captured_at']], on=K, how='left', validate='1:1')
if os.path.exists(OUT):   # a key the source no longer returns keeps its last state
    o = pd.read_parquet(OUT); x = pd.concat([o, x], ignore_index=True).drop_duplicates(K, keep='last')
# No release time from the source (all of 2012-01..2026-10, and gasoline always): modelled LATE, the Friday 17:00 ET after the week ends. EIA posts oil on
# Wednesday and gas on Thursday, one or two days later in holiday weeks. Weeks it posted later than that Friday (2013 shutdown, 2022-06 server failure,
# 2023-11 system upgrade, 2025-12 Christmas closure): one week more. Only for rows first held by BACKFILL: a later row keeps our own capture, so a week
# EIA posts late is never stamped before it was public (quantum-reviewer d2f7e338). quantum-data faf4b3eb, plan:P20.
BACKFILL = pd.Timestamp('2026-12-07 00:05:47', tz='UTC')
LATE = {'2013-10-11', '2013-10-18', '2022-06-17', '2023-11-03', '2025-12-19'}
w = pd.to_datetime(x.weekEnding); assert (w.dt.dayofweek == 4).all()
m = (w + pd.to_timedelta([14 if t in LATE else 7 for t in w.dt.strftime('%Y-%m-%d')], unit='D') + pd.Timedelta(hours=17)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
x['available_at'] = x.available_at.where(x.releaseAt.notna(), x.captured_at.where((x.captured_at < m) | (x.captured_at > BACKFILL), m))
assert x.available_at.notna().all() and x.captured_at.notna().all()
for p, y in ((SNAP, snap), (OUT, x)):
    y.reset_index(drop=True).to_parquet(p + '.part', index=False); os.replace(p + '.part', p)
print('eia_weekly_consensus', j['count'], 'truncated', j['truncated'], 'series', d.series.nunique(), d.weekEnding.min(), d.weekEnding.max(),
      'with consensus', int(d.consensus.notna().sum()), flush=True)
