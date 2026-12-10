"""apis russell-reconstitution-changes (FTSE Russell preliminary/updated/final add-delete lists, 2019+) ->
refdata/russell_recon_changes.parquet. Full pull + upsert each run (Fridays May-July by cron, plus monthly).
available_at = min(publishedAt, waybackCapturedAt). publishedAt is the list date 18:00 ET (ASSUMED by apis, see
publishedAtSource); a Wayback capture earlier than that proves earlier availability. Key: listDate+stage+index+change+ticker.
"""
import os, pandas as pd, _apis_util as u

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/russell_recon_changes.parquet'
j = u.call('russell-reconstitution-changes', {'maxItems': 1000000})
if not j:
    raise SystemExit('gateway call failed')
d = pd.DataFrame(j['items'])
for c in ['publishedAt', 'waybackCapturedAt']:
    d[c] = pd.to_datetime(d[c], utc=True, errors='coerce')
d['available_at'] = d[['publishedAt', 'waybackCapturedAt']].min(axis=1)
d['available_at_basis'] = (d.waybackCapturedAt < d.publishedAt).map({True: 'wayback', False: 'publishedAt'})
d['captured_at'] = pd.Timestamp.now(tz='UTC')
n0 = 0
if os.path.exists(OUT):
    old = pd.read_parquet(OUT); n0 = len(old)
    d = pd.concat([old, d], ignore_index=True)
d = d.drop_duplicates(['listDate', 'stage', 'index', 'change', 'ticker'], keep='first').sort_values('available_at').reset_index(drop=True)
# reconEffectiveDate / effectiveAfterCloseOf from apis are 'last Friday of June' (2023 shows 06-30; LSEG release says 06-23; quantum-data 12-10
# 66fe8d36). Both now come ONLY from russell_recon_dates_v1 (dates read on LSEG schedule releases); a year with no read release is null.
_rd = pd.read_parquet(os.path.join(os.path.dirname(OUT), 'russell_recon_dates_v1.parquet'))
_rd = dict(zip(_rd[_rd.cycle == 'june'].recon_date.astype(str).str[:4], _rd[_rd.cycle == 'june'].recon_date.astype(str)))
_y = d.listDate.astype(str).str[:4]
d['reconEffectiveDate'] = _y.map(_rd); d['effectiveAfterCloseOf'] = d['reconEffectiveDate']
d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('russell_recon_changes', j['count'], 'truncated', j['truncated'], 'new', len(d) - n0, 'total', len(d),
      d.listDate.min(), d.listDate.max(), d.available_at_basis.value_counts().to_dict(), flush=True)
