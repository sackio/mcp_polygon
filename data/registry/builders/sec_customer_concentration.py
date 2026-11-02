"""apis sec-customer-concentration (XBRL customer-concentration facts from SEC financial-statement notes, 2010+) ->
refdata/sec_customer_concentration.parquet. Full re-pull per run (monthly, after apis' 4th-of-month refresh), paged by
accepted year + offset. available_at = accepted (UTC, EDGAR acceptance). dimensions kept as JSON {axis: member}.
ticker = apis' map from TODAY's SEC company_tickers.json (NOT point-in-time: delisted filers null, reused tickers wrong);
use cik to join. Key: adsh + tag + ddate + qtrs + uom + segments + coreg.
"""
import os, json, pandas as pd, _apis_util as u
from _apis_util import edgar_utc

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_customer_concentration_v2.parquet'  # v2 2026-10-31: v1 read apis' Eastern 'accepted' (labelled Z) as UTC, 4-5 h early; v1 frozen
CAP = 200000
import sys, time
YEARS = [int(a) for a in sys.argv[1:]] or list(range(2009, pd.Timestamp.now().year + 1))  # args = refill those years
rows = []
for y in YEARS:
    off, tries = 0, 0
    while True:
        j = u.call('sec-customer-concentration', {'acceptedFrom': f'{y}-01-01', 'acceptedTo': f'{y + 1}-01-01', 'maxItems': CAP, 'offset': off})
        if not j:
            raise SystemExit(f'gateway call failed {y} {off}')
        if not j['items'] and off == 0 and y >= 2010 and tries < 3:  # 10-26: 2021 and 2023 came back empty once, silently
            tries += 1; time.sleep(30); continue
        if not j['items'] and off == 0 and y >= 2010:
            raise SystemExit(f'year {y} returned 0 rows')
        rows += j['items']
        if not j['truncated'] or not j['items']:
            break
        off += len(j['items'])
    print(y, len(rows), flush=True)
d = pd.DataFrame(rows)
d['dimensions'] = d.dimensions.map(lambda v: json.dumps(v, sort_keys=True) if isinstance(v, dict) else v)
d['available_at'] = edgar_utc(d.accepted) + pd.Timedelta(minutes=1)  # 'accepted' is EASTERN wall clock rounded to the minute despite its Z (EDGAR 0001829126-25-008937: 06:03:59 ET -> '06:04:00Z'); +1 min covers the rounding
d['captured_at'] = pd.Timestamp.now(tz='UTC')
if sys.argv[1:] and os.path.exists(OUT):
    d = pd.concat([pd.read_parquet(OUT), d], ignore_index=True)
n0 = len(d)
d = d.drop_duplicates(['adsh', 'tag', 'ddate', 'qtrs', 'uom', 'segments', 'coreg']).sort_values('available_at').reset_index(drop=True)
d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('sec_customer_concentration', n0, 'kept', len(d), 'filers', d.cik.nunique(), d.available_at.min(), d.available_at.max(), flush=True)
