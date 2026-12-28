"""apis dod-contract-announcements (war.gov / defense.gov daily contract releases, 2014-07+) -> refdata/dod_contract_announcements.parquet,
one row per award paragraph. Pulls the slug's full store each run (it ignores date params as of 2026-10-26) and upserts.
available_at: apis availableAt when present (its first-sight time if war.gov posted >4h late); else releasedAt when releaseTimeSource == 'rss' (MEASURED publish time, 2024-09+); otherwise releaseDate 17:30
America/New_York (the release is scheduled ~17:00 ET; +30 min buffer per policy desk). releaseTimeSource kept.
Key: releaseDate + agency + seq.
"""
import os, json, pandas as pd, _apis_util as u

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/dod_contract_announcements_v2.parquet'  # v2 2026-10-31: apis 99afc5c fixed RSS rows paired with the next item's date/title; v1 frozen
j = u.call('dod-contract-announcements', {'maxItems': 1000000})
if not j or not j.get('count'):
    raise SystemExit(f'gateway call failed or empty: {j and {k: v for k, v in j.items() if k != "items"}}')
d = pd.DataFrame(j['items'])
for c in ['amountsMentioned', 'contractNumbers']:
    d[c] = d[c].map(lambda v: json.dumps(v) if isinstance(v, (list, dict)) else v)
d['releasedAt'] = pd.to_datetime(d.releasedAt, utc=True, errors='coerce')
sched = (pd.to_datetime(d.releaseDate) + pd.Timedelta(hours=17, minutes=30)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
d['available_at'] = d.releasedAt.where(d.releaseTimeSource.eq('rss') & d.releasedAt.notna(), sched)
if 'availableAt' in d:  # apis 2026-10-26: = its first sight when a release posts >4h after pubDate; authoritative
    d['availableAt'] = pd.to_datetime(d.availableAt, utc=True, errors='coerce')
    d['available_at'] = d.availableAt.fillna(d.available_at)
d['captured_at'] = pd.Timestamp.now(tz='UTC')
n0 = 0
if os.path.exists(OUT):
    old = pd.read_parquet(OUT); n0 = len(old)
    d = pd.concat([old, d], ignore_index=True)
k = ['releaseDate', 'agency', 'seq']  # latest apis row wins (availableAt can be corrected); captured_at stays first-seen
d['captured_at'] = d.groupby(k).captured_at.transform('min')
d = d.drop_duplicates(k, keep='last').sort_values('available_at').reset_index(drop=True)
d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('dod_contract_announcements', j['count'], 'truncated', j['truncated'], 'new', len(d) - n0, 'total', len(d),
      d.releaseDate.min(), d.releaseDate.max(), flush=True)

# Ticker-mapping vintages (quantum-navigator 11-16): apis rewrites ticker/issuer/matchType/parent* in place on every pull, and the
# upsert above keeps the latest. Append every change to an append-only table so a replay can read the mapping as known at t.
# Seeded 11-16 from v1 (frozen file, written 2026-10-31 11:30Z, before the v2 rebuild) then v2 as of the seed run.
MV = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/dod_contract_ticker_map_vintages.parquet'
MC = ['ticker', 'issuer', 'matchType', 'parent', 'parentUei', 'parentAsOf', 'parentTicker']
cur = d[k + MC].copy(); cur['known_at'] = pd.Timestamp.now(tz='UTC')
if os.path.exists(MV):
    v = pd.read_parquet(MV)
    last = v.sort_values('known_at').drop_duplicates(k, keep='last')
    j2 = cur.merge(last[k + MC], on=k, how='left', suffixes=('', '_p'), indicator=True)
    chg = (j2._merge == 'left_only') | pd.concat([j2[c].astype('string').fillna('') != j2[c + '_p'].astype('string').fillna('') for c in MC], axis=1).any(axis=1)
    add = cur[chg.values]
    if len(add):
        pd.concat([v, add], ignore_index=True).to_parquet(MV + '.part', index=False); os.replace(MV + '.part', MV)
    print('ticker_map_vintages: +', len(add), 'rows', flush=True)
    open(MV + '.checked', 'a').close(); os.utime(MV + '.checked')   # ran OK, maybe nothing new: build_catalog reads this as fresh (read STALE 12-28 after four quiet days)
