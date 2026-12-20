#!/usr/bin/env python3
"""DefiLlama captures NEW in the as-of registry (quantum-navigator yes, 2026-12-19 bb93326f): defillama_chains_vintages,
defillama_stablecoins_vintages, defillama_protocols_top500_vintages. Each row is one entity as captured at available_at (fetch time,
UTC, to the second); a row is appended only when the entity's values changed (builders/crypto_deribit_defillama.py via _apis_util.merge),
so the newest row per entity with available_at <= as_of is what was known then. DefiLlama itself restates history, which is why the
store refuses its live API in replay; these captures are first-seen values. Captures 2026-10-21..2026-11-08 (6-hourly), NONE
2026-11-08 14:30Z..2026-12-20 00:13Z (the server5 loop had stopped), then 6-hourly again (k8s CronJob massive/massive-defillama-vintages,
mcp_polygon@5827cbf). A replay in the gap reads the 11-08 capture as newest. An entity that left the top 500 keeps its last row.
MEASURED 12-19: 0 duplicate (entity, available_at), 0 null entity. plan:P20"""
import json, os, sys
import pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = live.get('aliases') or {}; by = {d['name']: d for d in ds}
LOC = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'; SRC = os.environ.get('REFDATA', '/mnt/server6_nvme_c/massive-refdata')
T = {'string': 'string', 'double': 'float64', 'bool': 'bool', 'int64': 'int64', 'timestamp[us, tz=UTC]': 'timestamp_us_utc', 'timestamp[ns, tz=UTC]': 'timestamp_ns_utc'}
for n, k, what in (('defillama_chains_vintages', 'name', 'chain TVL (tvlUsd) per chain'),
                   ('defillama_stablecoins_vintages', 'name', 'stablecoin circulating supply, price and peg per stablecoin'),
                   ('defillama_protocols_top500_vintages', 'slug', 'protocol TVL, mcap and 1h/1d/7d changes, top 500 by TVL at each capture')):
    assert n not in by
    sc = {f.name: T[str(f.type)] for f in pq.read_schema(f'{SRC}/{n}.parquet')}
    ds.append({'name': n, 'publisher': 'massive', 'owner': 'massive', 'schema': sc, 'key': [k, 'available_at'], 'event_time_col': 'available_at',
               'stamping': {'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': [k]},
               'frontier': {'kind': 'schedule', 'schedule': 'k8s CronJob massive/massive-defillama-vintages every 6 h at :23 (append on change); no captures 2026-11-08 14:30Z..2026-12-20 00:13Z'},
               'revisions': {'class': 'versioned', 'from': '2026-10-21'}, 'pit_from': '2026-10-21',
               'provenance': {'kind': 'fact', 'producer': f'DefiLlama {what}, captured via the apis proxy (defillama-defi-data) by builders/crypto_deribit_defillama.py defillama; available_at = fetch time; first-seen values, never rewritten. Gap 2026-11-08 14:30Z..2026-12-20 00:13Z: a replay there reads the 11-08 capture as newest.'},
               'planted_future': {'key': {k: '__planted__', 'available_at': '2099-01-01T00:00:00Z'}},
               'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live', 'replay'], 'mode': 'reference',
               'storage': {'format': 'file', 'location': LOC, 'glob': f'{n}.parquet'}, 'entity_col': k,
               'source': {'endpoint': None, 'lane': None, 'class': 'third_party'}})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'][:12]); print(open(f'{G}/entries_to_sign.tsv').read())
