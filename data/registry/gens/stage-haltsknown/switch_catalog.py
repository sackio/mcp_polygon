#!/usr/bin/env python3
"""Catalog half of stage-haltsknown. Run under flock /tmp/wdcat.lock, only at navigator's switch, after quantum-data's combined file exists and tradedesk has old and new path.
OUT=<dir> writes the three files there instead of live (test). external.json gets the new path (it wins over the scanned refdata file); meta.json loses avail_absent, which the scan would add back. plan:P20"""
import json, os
import pyarrow.parquet as pq
R = '/mnt/nas/data/code/forks/mcp_polygon/data/registry'; O = os.environ.get('OUT') or R
F = os.environ.get('HALTS_FILE', '/mnt/server5/zquantum/qf-data/refdata/us_trading_halts.parquet'); CV = os.environ.get('COVER_FILE', '/mnt/server5/zquantum/qf-data/refdata/us_halts_coverage_v1.parquet')
cols = lambda p: [[f.name, str(f.type)] for f in pq.read_schema(p)]
have = lambda p: os.path.exists(p) or not os.environ.get("OUT")   # a staged copy (OUT) may be made before the combined file exists
hc, cc = (cols(p) if have(p) else None for p in (F, CV)); assert hc is None or {"known_at", "resumption_known_at", "known_basis"} <= {c for c, _ in hc}; assert os.environ.get("OUT") or "carries" in {c for c, _ in cc}
m, x, c = (json.load(open(f'{R}/{f}.json')) for f in ('meta', 'external', 'catalog'))
one = lambda l, n: next(e for e in l if e['name'] == n)
h = {'asof_cadence': 'static', 'avail_offset_s': 15, 'avail_col': 'served_at', 'latest_per': ['symbol', 'haltTime'],
     'asof_cadence_basis': 'quantum-data 12-26 (halts_publish.py): served_at = when the halt or its resume was known, MEASURED by our capture from 2026-12-11 08:33 ET, MODELLED (+900 s) before',
     'builder': 'quantum-feed crates/qf-data/pipeline/refdata-scripts/halts_publish.py over data/refdata/us_trading_halts.parquet (builders/us_trading_halts.py) and our own capture',
     'refresh': 'as each 60 s poll ends, Mon-Fri 03:55-20:10 ET (qd-nasdaq-halts)',
     'traps': 'One halt can have several rows over time: keep the newest per (symbol, haltTime). reasonCode "" = code not known yet. Resume fields are empty until the resume was known. 6 busy days (2015-08-24, 2020-03-09/12/16/18/19) may miss rows. LUDP only from 2013-05-10. market is null on every MODELLED row.'}
e = one(c['datasets'], 'us_trading_halts'); e.pop('avail_absent', None); m['us_trading_halts'].pop('avail_absent', None)
e.update(h, path=F); m["us_trading_halts"].update(h)
if hc: e.update(columns=hc, rows=pq.read_metadata(F).num_rows, bytes=os.path.getsize(F))
assert not any(d['name'] == 'us_trading_halts' for d in x)
x.append({'name': 'us_trading_halts', 'path': F, **{k: m['us_trading_halts'][k] for k in ('description', 'source', 'consumers')}, 'owner': 'massive', 'upstream': 'quantum-data', **h})
g = {'asof_cadence': 'static', 'avail_offset_s': 15, 'refresh': 'as each 60 s poll ends, Mon-Fri 03:55-20:10 ET (qd-nasdaq-halts)', 'traps': 'carries lists which venues and codes the feed carries: a code not listed is unknown, never not halted. Polls every 15 s to 2026-12-24, every 60 s from 12-25.'}
one(x, 'us_halts_coverage_v1').update(g); one(c['datasets'], 'us_halts_coverage_v1').update(g, columns=cc)
for f, j, esc in (('meta', m, False), ('external', x, False), ('catalog', c, True)):
    open(f'{O}/{f}.json.hk', 'w').write(json.dumps(j, indent=1, ensure_ascii=esc)); os.replace(f'{O}/{f}.json.hk', f'{O}/{f}.json')
print('written', O)
