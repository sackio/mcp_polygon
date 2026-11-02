"""OpenFEMA DisasterDeclarationsSummaries v2 (1953+) -> refdata/fema_disaster_declarations.parquet.
One row per femaDeclarationString + designated area (state/county FIPS). declarationDate carries no time of day, so
available_at = declarationDate + 1 day (00:00 UTC), an estimate; first_seen_at records our own first capture of each row.
incidentEndDate and closeoutDate fill in later and are the current state. Refetched in full each run (~70k rows).
"""
import os, requests, pandas as pd

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/fema_disaster_declarations.parquet'
U = 'https://www.fema.gov/api/open/v2/DisasterDeclarationsSummaries'
S = requests.Session()
NOW = pd.Timestamp.now(tz='UTC').floor('s')
rows, skip = [], 0
while True:
    r = S.get(U, params={'$top': 10000, '$skip': skip, '$orderby': 'id'}, timeout=180).json()['DisasterDeclarationsSummaries']
    rows += r
    if len(r) < 10000:
        break
    skip += len(r)
d = pd.DataFrame(rows).drop(columns=['hash'], errors='ignore')
for c in ['declarationDate', 'incidentBeginDate', 'incidentEndDate', 'disasterCloseoutDate', 'lastIAFilingDate', 'lastRefresh']:
    if c in d:
        d[c] = pd.to_datetime(d[c], utc=True, errors='coerce')
d['available_at'] = d.declarationDate.dt.normalize() + pd.Timedelta(days=1)
d['captured_at'] = NOW
old = pd.read_parquet(OUT, columns=['id', 'first_seen_at']) if os.path.exists(OUT) else pd.DataFrame(columns=['id', 'first_seen_at'])
d = d.drop_duplicates('id', keep='last').merge(old, on='id', how='left')
d['first_seen_at'] = pd.to_datetime(d.first_seen_at, utc=True).fillna(NOW)
d.sort_values('available_at').reset_index(drop=True).to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('fema_disaster_declarations', len(d), 'declarations', d.disasterNumber.nunique(), d.declarationDate.min(),
      d.declarationDate.max(), flush=True)
