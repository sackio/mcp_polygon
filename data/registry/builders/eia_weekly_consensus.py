"""apis eia-weekly-consensus (EIA weekly storage/inventory actuals + street consensus, forward-recorded from 2026-10-26) ->
refdata/eia_weekly_consensus.parquet. One row per series+weekEnding, LATEST state (consensus and actual fill in over the
week); the record carries its own PIT stamps: consensusFirstSeenAt/consensusLastSeenAt (when apis saw the consensus) and
releaseAt (EIA release). available_at = releaseAt for the actual; use consensusFirstSeenAt for the consensus. Rows before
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
for p, keep in ((SNAP, None), (OUT, 'last')):
    x = pd.concat([pd.read_parquet(p), d], ignore_index=True) if os.path.exists(p) else d
    x = x.drop_duplicates([c for c in x.columns if c != 'captured_at'], keep='first') if keep is None else \
        x.sort_values('captured_at').drop_duplicates(['series', 'weekEnding'], keep='last')
    x.reset_index(drop=True).to_parquet(p + '.part', index=False); os.replace(p + '.part', p)
print('eia_weekly_consensus', j['count'], 'truncated', j['truncated'], 'series', d.series.nunique(), d.weekEnding.min(), d.weekEnding.max(),
      'with consensus', int(d.consensus.notna().sum()), flush=True)
