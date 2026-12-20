#!/usr/bin/env python3
"""stage-urules: universe_rules_v1, named universe-screen rules as data for qf-library universe_def (security_type / symbol by NAME;
lib/xsect-universe-def 26100dff3 + e478a644b; Ben #quantum-navigator 2026-12-10 13:36 "library can't have data hidden in it").
quantum-data ASSIGN 21b8502f + thread-quantum-navigator-5 ASSIGN 1d7b823c, 12-20 09:16Z. plan:P20
  source data/refdata/universe_rules_v1.parquet, written by builders/universe_rules.py (values copied verbatim from tradedesk@d105f4dc99,
  cited per row). Key [name, available_at], latest_per [name]. FOR THE REVIEWER: the first version of each rule is stamped 2000-01-01Z
  (visible to every replay). A rule is a book parameter, not a market observation: the same values declared inline in a row carry no
  stamp at all, and a named rule must resolve wherever the inline one would. A change is a NEW row stamped at write time; old rows stay."""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
assert 'universe_rules_v1' not in old
SRC = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/universe_rules_v1.parquet'
SCHEMA = {'name': 'string', 'kind': 'string', 'decl': 'json', 'source': 'string', 'note': 'string', 'available_at': 'timestamp_ns_utc'}
import pyarrow.parquet as pq
assert pq.read_schema(SRC).names == list(SCHEMA), pq.read_schema(SRC).names
e = copy.deepcopy(next(d for d in ds if d['name'] == 'borrow_proxy_daily_v2'))
for k in ('entity_col', 'value_kind'): e.pop(k, None)
e.update(name='universe_rules_v1', owner='massive', schema=SCHEMA, key=['name', 'available_at'], event_time_col='available_at',
         stamping={'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': ['name']},
         frontier={'kind': 'schedule', 'schedule': 'manual: rebuilt by builders/universe_rules.py when a rule is added or changed'},
         revisions={'class': 'versioned', 'from': '2026-12-20'}, pit_from='2000-01-01', modes=['live', 'replay'],
         provenance={'kind': 'computed', 'producer': 'data/registry/builders/universe_rules.py: one row per (name, available_at); kind '
                     'security_type -> decl = qf-library SecurityTypeDecl, kind symbol -> decl = SymbolDecl (JSON, deny_unknown_fields); '
                     'values verbatim from the cited book source; first version stamped 2000-01-01Z (book parameter, not an observation), '
                     'a change is a new row stamped at write time'},
         planted_future={'key': {'name': '__planted__', 'available_at': '2099-01-01T00:00:00Z'}},
         storage={'format': 'file', 'location': os.path.dirname(SRC), 'glob': os.path.basename(SRC)},
         market_wide=True, source={'endpoint': None, 'lane': None, 'class': 'derived'})
ds.append(e); ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
