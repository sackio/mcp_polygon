#!/usr/bin/env python3
"""mode + storage for every registry_v0 entry (quantum-engine datasets.md, quantum-feed@1402f597d; navigator ATC 3e2a389e/d2eb9a66: + format "file").
versions  = quantum-data as-of store /mnt/db/quantum/qf-data/asof/<name> (has versions.parquet)
snapshots = refdata/_snapshots/<name> (has _captures.tsv)
file      = catalog path (parquet path or glob), knowable-at from the entry's rule
mode: event = immutable + row avail_col + event-id key (or navigator pinned); else reference. Writes gens/stage-ms/mode_storage.json + event_set.tsv."""
import json, os, re
R = '/mnt/nas/data/code/forks/mcp_polygon/data/registry/'; S = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_snapshots/'
V = '/mnt/db/quantum/qf-data/asof/'
PIN = {'stock_day_aggs_unadj': 'reference', 'sec_filing_events_v2': 'event'}
GLOB = {'ticker_ref_snapshots': '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/ticker_ref_snapshots/*.parquet'}
EVKEY = re.compile(r'accession|(^|_)id$|url|event|headline|article|filing|news', re.I)
reg = json.load(open(R + 'registry_v0.json'))['datasets']
cat = {e['name']: e for e in json.load(open(R + 'catalog.json'))['datasets'] if 'name' in e}
out, ev, miss = {}, [], []
for e in reg:
    n = e['name']; st = e.get('stamping') or {}; c = cat.get(n) or {}
    if os.path.exists(V + n + '/versions.parquet'): s = {'format': 'versions', 'location': V + n}
    elif os.path.exists(S + n + '/_captures.tsv'): s = {'format': 'snapshots', 'location': S + n}
    else:
        p = c.get('path') or c.get('location') or c.get('file') or GLOB.get(n)
        if not p: miss.append(n); continue
        s = {'format': 'file', 'location': p}
    if n in PIN: m = PIN[n]
    else:
        m = 'event' if ((e.get('revisions') or {}).get('class') == 'immutable' and st.get('avail_col') and 'latest_per' not in st
                         and st.get('asof_basis') not in ('period', 'file') and any(EVKEY.search(k) for k in (e.get('key') or []))) else 'reference'
    if m == 'event': ev.append((n, ','.join(e.get('key') or []), json.dumps(st.get('avail_col'))))
    out[n] = {'mode': m, 'storage': s}
json.dump(out, open(R + 'gens/stage-ms/mode_storage.json', 'w'), indent=1)
open(R + 'gens/stage-ms/event_set.tsv', 'w').write('name\tkey\tavail_col\n' + ''.join('\t'.join(r) + '\n' for r in ev))
from collections import Counter
print('entries', len(reg), 'assigned', len(out), 'no_location', len(miss), miss[:20])
print(Counter(v['storage']['format'] for v in out.values()), Counter(v['mode'] for v in out.values()))
