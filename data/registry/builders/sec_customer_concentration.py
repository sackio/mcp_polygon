"""apis sec-customer-concentration (XBRL customer-concentration facts from SEC financial-statement notes, 2010+) ->
refdata/sec_customer_concentration.parquet. Full re-pull per run (monthly, after apis' 4th-of-month refresh), paged by
accepted year + offset. available_at = accepted (UTC, EDGAR acceptance). dimensions kept as JSON {axis: member}.
ticker = apis' map from TODAY's SEC company_tickers.json (NOT point-in-time: delisted filers null, reused tickers wrong);
use cik to join. Key: adsh + tag + ddate + qtrs + uom + segments + coreg.
"""
import os, json, pandas as pd, _apis_util as u
from _apis_util import edgar_utc

OUT = os.environ.get('SCC_OUT') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_customer_concentration_v2.parquet'  # v2 2026-10-31: v1 read apis' Eastern 'accepted' (labelled Z) as UTC, 4-5 h early; v1 frozen
CAP = 200000
import sys, time
YEARS = [int(a) for a in sys.argv[1:]] or list(range(2009, pd.Timestamp.now().year + 1))  # args = refill those years
# 11-29 memory-bounded (k8s move; 2.1M items held as dicts OOMed at 4Gi): each page becomes a frame of the output columns (dimensions as
# JSON, available_at) and is appended to a parquet file at once; dedup (first occurrence, as drop_duplicates) and the available_at sort
# run in DuckDB. Output columns and types are those of the previous file (OUT_SCHEMA); an item field not in it is dropped, as before
# it would have been added, so a new upstream field shows up as a schema warning rather than silently.
import duckdb, shutil, pyarrow as pa, pyarrow.parquet as pq
OUT_SCHEMA = pa.schema([(c, pa.string()) for c in ('adsh', 'cik', 'company', 'form', 'period', 'fy', 'fp', 'accepted', 'tag', 'version',
                         'ddate', 'qtrs', 'uom')] + [('value', pa.float64())] + [(c, pa.string()) for c in ('segments', 'dimensions', 'coreg',
                         'source', 'ticker')] + [('available_at', pa.timestamp('ns', tz='UTC')), ('captured_at', pa.timestamp('us', tz='UTC'))])
TMP = os.environ.get('SCC_TMP', '/tmp/scc'); shutil.rmtree(TMP, ignore_errors=True); os.makedirs(TMP + '/duck')
NOW = pd.Timestamp.now(tz='UTC'); W = pq.ParquetWriter(TMP + '/pages.parquet', OUT_SCHEMA.append(pa.field('ord', pa.int64()))); n = 0; extra = set()
def page(items):
    global n
    if not items: return   # the last page of a truncated year can be empty
    d = pd.DataFrame(items)
    extra.update(set(d.columns) - set(OUT_SCHEMA.names))
    d['dimensions'] = d.dimensions.map(lambda v: json.dumps(v, sort_keys=True) if isinstance(v, dict) else v) if 'dimensions' in d else None
    d['available_at'] = edgar_utc(d.accepted) + pd.Timedelta(minutes=1)  # 'accepted' is EASTERN wall clock rounded to the minute despite its Z (EDGAR 0001829126-25-008937: 06:03:59 ET -> '06:04:00Z'); +1 min covers the rounding
    d['captured_at'] = NOW
    d = d.reindex(columns=OUT_SCHEMA.names); d['ord'] = range(n, n + len(d)); n += len(d)
    W.write_table(pa.Table.from_pandas(d, schema=W.schema, preserve_index=False))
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
        page(j['items'])
        if not j['truncated'] or not j['items']:
            break
        off += len(j['items'])
    print(y, n, flush=True)
W.close()
if extra: print('WARNING fields not in OUT_SCHEMA, dropped:', sorted(extra), flush=True)
con = duckdb.connect(config={'memory_limit': os.environ.get('SCC_DUCK_MEM', '2GB'), 'threads': 2, 'temp_directory': TMP + '/duck',
                             'max_temp_directory_size': '2GB'})
COLS = ', '.join('"%s"' % c for c in OUT_SCHEMA.names)
src = f"SELECT * FROM read_parquet('{TMP}/pages.parquet')"
if sys.argv[1:] and os.path.exists(OUT):   # refill years: previous rows first, so drop_duplicates-first keeps them
    src = f"SELECT {COLS}, file_row_number - 100000000000 AS ord FROM read_parquet('{OUT}', file_row_number=true) UNION ALL " + src
k = ', '.join('"%s"' % c for c in ('adsh', 'tag', 'ddate', 'qtrs', 'uom', 'segments', 'coreg'))
n0 = con.execute(f"SELECT count(*) FROM ({src})").fetchone()[0]
r = con.execute(f"""SELECT {COLS} FROM ({src})
    QUALIFY row_number() OVER (PARTITION BY {k} ORDER BY ord) = 1 ORDER BY available_at NULLS LAST, ord""").fetch_record_batch(500_000)
w = pq.ParquetWriter(OUT + '.part', OUT_SCHEMA); kept = 0
for b in r: w.write_table(pa.Table.from_batches([b]).cast(OUT_SCHEMA)); kept += b.num_rows
w.close(); os.replace(OUT + '.part', OUT)
f, lo, hi = con.execute(f"SELECT count(DISTINCT cik), min(available_at), max(available_at) FROM read_parquet('{OUT}')").fetchone()
print('sec_customer_concentration', n0, 'kept', kept, 'filers', f, lo, hi, flush=True)
shutil.rmtree(TMP, ignore_errors=True)
