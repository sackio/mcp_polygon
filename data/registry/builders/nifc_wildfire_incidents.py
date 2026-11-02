"""NIFC WFIGS wildland-fire incident locations (IRWIN-fed, 2014+) -> refdata/nifc_wildfire_incidents.parquet.
Source: services3.arcgis.com/T4QMspbfLg3qTGWY/.../WFIGS_Incident_Locations/FeatureServer/0, paged 2000 at a time.
One row per IrwinID, all incident types (filter IncidentTypeCategory == 'WF' for wildfires, 'RX' is prescribed burns).
PIT: available_at = max(FireDiscoveryDateTime, CreatedOnDateTime), the later of the discovery and the record entering
IRWIN. Size, cause, containment and out times are the CURRENT state, not as-of available_at. Refetched in full each run
(about 430k rows); rows are upserted on IrwinID so the latest state wins and first_seen_at records our first capture.
"""
import os, requests, pandas as pd

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/nifc_wildfire_incidents.parquet'
U = 'https://services3.arcgis.com/T4QMspbfLg3qTGWY/arcgis/rest/services/WFIGS_Incident_Locations/FeatureServer/0/query'
F = ['IrwinID', 'UniqueFireIdentifier', 'IncidentName', 'IncidentTypeCategory', 'IncidentTypeKind', 'FireDiscoveryDateTime',
     'CreatedOnDateTime_dt', 'ModifiedOnDateTime_dt', 'ContainmentDateTime', 'ControlDateTime', 'FireOutDateTime',
     'POOState', 'POOCounty', 'InitialLatitude', 'InitialLongitude', 'DiscoveryAcres', 'IncidentSize', 'FireCause',
     'FireCauseGeneral', 'POOLandownerCategory', 'IsFSAssisted', 'IsMultiJurisdictional', 'PercentContained',
     'EstimatedCostToDate', 'TotalIncidentPersonnel']
T = ['FireDiscoveryDateTime', 'CreatedOnDateTime_dt', 'ModifiedOnDateTime_dt', 'ContainmentDateTime', 'ControlDateTime',
     'FireOutDateTime']
S = requests.Session()
NOW = pd.Timestamp.now(tz='UTC').floor('s')
rows, off = [], 0
while True:
    for _ in range(4):
        try:
            r = S.get(U, params={'where': '1=1', 'outFields': ','.join(F), 'orderByFields': 'OBJECTID', 'resultOffset': off,
                                 'resultRecordCount': 2000, 'returnGeometry': 'false', 'f': 'json'}, timeout=120).json()
            break
        except (requests.RequestException, ValueError):
            r = None
    if not r or 'features' not in r:
        raise SystemExit(f'query failed at offset {off}')
    rows += [f['attributes'] for f in r['features']]
    if not r.get('exceededTransferLimit') and len(r['features']) < 2000:
        break
    off += len(r['features'])
d = pd.DataFrame(rows)
for c in T:
    d[c] = pd.to_datetime(d[c], unit='ms', utc=True, errors='coerce')
d['available_at'] = d[['FireDiscoveryDateTime', 'CreatedOnDateTime_dt']].max(axis=1)
d['captured_at'] = NOW
old = pd.read_parquet(OUT, columns=['IrwinID', 'first_seen_at']) if os.path.exists(OUT) else pd.DataFrame(columns=['IrwinID', 'first_seen_at'])
d = d.drop_duplicates('IrwinID', keep='last').merge(old, on='IrwinID', how='left')
d['first_seen_at'] = pd.to_datetime(d.first_seen_at, utc=True).fillna(NOW)
d.sort_values('available_at').reset_index(drop=True).to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('nifc_wildfire_incidents', len(d), 'wf', int((d.IncidentTypeCategory == 'WF').sum()), d.FireDiscoveryDateTime.min(),
      d.FireDiscoveryDateTime.max(), flush=True)
