"""NWS watches/warnings/advisories (VTEC), from the Iowa Environmental Mesonet archive -> refdata/nws_vtec_events.parquet.
Source: mesonet.agron.iastate.edu/cgi-bin/request/gis/watchwarn.py (accept=csv), fetched one month at a time, 2010+.
One row per VTEC event (wfo+phenomena+significance+eventid+vtec_year) per UGC zone/county; state = ugc[:2].
PIT: available_at = the timestamp in product_id (the text product this row came from was released then), falling back
to utc_prodissue. utc_prodissue alone is unsafe: in 2026-09/10 a sample row had it 11h AFTER its product_id time. utc_issue
is the event BEGIN and can be later. utc_init_expire is the expiry as first issued. status, utc_expire and utc_updated are the
event's FINAL state after extensions/cancellations, so they are not knowable at available_at.
Kept phenomena: winter (WS BZ IS LE WW), cold (EC WC HZ FZ), fire (FW), flood (FL FA FF), wind (HW), heat (EH XH HT),
tropical (HU TR SS), tornado (TO). No polygons (csv omits geometry). Usage: nws_vtec_events.py [YYYY-MM start] (default
2010-01); months already stored are skipped except the last two, which are refetched.
"""
import os, sys, io, requests, pandas as pd
from concurrent.futures import ThreadPoolExecutor

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/nws_vtec_events.parquet'
U = 'https://mesonet.agron.iastate.edu/cgi-bin/request/gis/watchwarn.py?accept=csv&sts={}T00:00Z&ets={}T00:00Z'
KEEP = set('WS BZ IS LE WW EC WC HZ FZ FW FL FA FF HW EH XH HT HU TR SS TO'.split())
S = requests.Session()
NOW = pd.Timestamp.now(tz='UTC').floor('s')
T = ['utc_issue', 'utc_expire', 'utc_prodissue', 'utc_updated', 'utc_polygon_begin', 'utc_polygon_end']


def month(m):
    a, b = m.strftime('%Y-%m-%d'), (m + pd.offsets.MonthBegin()).strftime('%Y-%m-%d')
    for _ in range(4):
        try:
            r = S.get(U.format(a, b), timeout=300)
            r.raise_for_status()
            d = pd.read_csv(io.StringIO(r.text), dtype=str)
            return d[d.phenomena.isin(KEEP)]
        except (requests.RequestException, pd.errors.ParserError):
            pass
    print('FAILED', a, flush=True)
    return None


start = pd.Timestamp(sys.argv[1] + '-01') if len(sys.argv) > 1 else pd.Timestamp('2010-01-01')
old = pd.read_parquet(OUT) if os.path.exists(OUT) else None
months = pd.date_range(start, NOW.tz_localize(None).normalize(), freq='MS')
if old is not None:
    have = set(old.available_at.dt.tz_localize(None).dt.to_period('M').dt.to_timestamp())
    months = [m for m in months if m not in have or m >= months[-2]]
with ThreadPoolExecutor(2) as ex:
    parts = [p for p in ex.map(month, months) if p is not None]
d = pd.concat(parts, ignore_index=True)
for c in T:
    d[c] = pd.to_datetime(d[c], utc=True, errors='coerce')
d['utc_init_expire'] = pd.to_datetime(d.utc_init_expire, format='%Y%m%d%H%M', utc=True, errors='coerce')
for c in ['eventid', 'vtec_year']:
    d[c] = pd.to_numeric(d[c], errors='coerce').astype('Int64')
d['area2d'] = pd.to_numeric(d.area2d, errors='coerce')
d['is_emergency'] = d.is_emergency.eq('True')
d['state'] = d.ugc.str[:2]
d['available_at'] = pd.to_datetime(d.product_id.str[:12], format='%Y%m%d%H%M', utc=True, errors='coerce').fillna(d.utc_prodissue)
d['captured_at'] = NOW
key = ['wfo', 'phenomena', 'significance', 'eventid', 'vtec_year', 'ugc']
x = pd.concat([d, old], ignore_index=True) if old is not None else d  # refetched months replace older final state
x = x.drop_duplicates(key, keep='first').sort_values(['available_at'] + key).reset_index(drop=True)
x.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('nws_vtec_events', len(x), 'new', len(d), 'months', len(months), x.available_at.min(), x.available_at.max(), flush=True)
