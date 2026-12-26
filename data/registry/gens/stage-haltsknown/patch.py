#!/usr/bin/env python3
"""stage-haltsknown: us_trading_halts and us_halts_coverage_v1 served from when each halt, resume and poll was known (navigator 7ad09d49; quantum-data 794579c8, 6c444c22; quantum-feed c85029ad5).
Publish ONLY when quantum-navigator calls the switch, together with quantum-data's new stores (halts_publish.py). SWITCH env = revisions.from of us_trading_halts: a change needs a new signature.
BASE env = registry to apply on (default live). Catalog half: switch_catalog.py beside this file. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = '/mnt/nas/data/code/forks/mcp_polygon/data/registry'
SWITCH = os.environ.get('SWITCH', '2026-12-28')
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
old = {n: Q.entry_sha256(d) for n, d in by.items()}
h = by['us_trading_halts']; T = 'timestamp_ns_utc'
assert h['stamping'].get('field_avail') and h['storage']['format'] == 'versions', 'already applied'
h['schema']['market'] = 'string'; h['schema'].update(known_at=T, resumption_known_at=T, known_basis='string')
h['stamping'] = {'asof_cadence': 'static', 'avail_col': 'served_at', 'avail_offset_s': 15, 'latest_per': ['symbol', 'haltTime']}
h['storage'] = {'format': 'file', 'location': '/mnt/server5/zquantum/qf-data/refdata', 'glob': 'us_trading_halts.parquet'}
h['revisions'] = {'class': 'versioned', 'from': SWITCH}
POLL = 'our capture qd-nasdaq-halts polls the Nasdaq Trader halts RSS every 60 s, Mon-Fri 03:55-20:10 America/New_York; halts_publish.py publishes as each poll ends'
h['frontier'] = {'kind': 'schedule', 'schedule': POLL}
h['provenance'] = {'kind': 'computed', 'producer':
    "quantum-data crates/qf-data/pipeline/refdata-scripts/halts_publish.py over massive refdata/us_trading_halts.parquet (Nasdaq Trader halt records, all history; builders/us_trading_halts.py) and our own "
    "60 s capture of the Nasdaq halts RSS (halts from 2026-12-11 08:33 ET, our first poll). One row per halt (symbol, haltTime) and moment something new was known of it; the newest row is its state, and a new code replaces the old one. "
    "Served 15 s after served_at = the later of known_at and resumption_known_at. known_basis MEASURED (halts from 2026-12-11 08:33 ET, our first poll): the end of the first of our polls that showed it, or massive's capture when our polls never did. "
    "known_basis MODELLED (earlier halts): halt + 900 s, resume + 900 s, moved to our next poll when the capture would not have been running. A row served before its resume is known has empty resume fields. "
    "A resume with a date and no time is served only after that day is over. TRAPS: reasonCode \"\" = code not known yet: history keeps only a halt's last code, or its code at massive's capture the next morning, so a MODELLED halt under any code "
    "but LUDP, LUDS, M, M1, M2 shows \"\" until its resume was known or massive captured that code, whichever is first; captured_at is empty on a row served before it; where a halt had several codes only the newest is served; busy days (>500 halts: 2015-08-24, 2020-03) may miss rows; market is null on every MODELLED row."}
c = by['us_halts_coverage_v1']
c['schema']['carries'] = 'string'
c['stamping'] = {'asof_cadence': 'static', 'avail_col': 'available_at', 'avail_offset_s': 15}
c['frontier']['schedule'] = POLL
c['provenance']['producer'] += (" Served 15 s after available_at. carries = which halts the feed carries, MIC:codes;MIC:codes, as our capture has shown them: a code not listed for a market is unknown, never not halted.")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if old[d['name']] != Q.entry_sha256(d)]; assert len(rows) == 2, rows
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print('gen', live['generation'][:12], '->', out['generation']); print(*rows, sep='\n')
