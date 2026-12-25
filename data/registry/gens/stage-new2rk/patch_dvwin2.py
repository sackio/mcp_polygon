#!/usr/bin/env python3
"""stage-dvwin2: thread-quantum-navigator-5 341b5eec (Ben #quantum-navigator 12-25 11:14; owner quantum-data, plan:P20).
Changed: dollar_volume_window_rank_pit_v1 gains rank_{cs,all,etf,unlev}_day_close and day_close, and (quantum-data 0f99f3fa) rank_all_day and rank_cs_day; and (thread-quantum-navigator-5 addf3e1c) the three-whole-months sum with its rank; no existing column changes.
REGISTRY env = live registry dir; BASE = registry to apply on; DW env = the parquet."""
import copy, json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.environ.get('REGISTRY') or os.path.dirname(os.path.dirname(G)); FROM = os.environ.get('FROM', '2026-12-28')
DW = os.environ.get('DW') or f'{G}/out/dollar_volume_window_rank_pit_v1.parquet'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
TY = {'timestamp[us]': 'timestamp[us]', 'timestamp[ns, tz=UTC]': 'timestamp_ns_utc', 'timestamp[us, tz=UTC]': 'timestamp_us_utc', 'string': 'string', 'large_string': 'string', 'double': 'float64', 'int64': 'int64', 'int32': 'int32'}
def sch(p): return {f.name: TY[str(f.type)] for f in pq.read_schema(p)}
def rep(t, a, b): assert t.count(a) == 1, a; return t.replace(a, b)
e = by['dollar_volume_window_rank_pit_v1']; was = dict(e['schema']); e['schema'] = sch(DW); add = {k: v for k, v in e['schema'].items() if k not in was}
assert {k: e['schema'].get(k) for k in was} == was and set(add) == {'day_close', 'rank_all_day', 'rank_cs_day', 'rank_csadr_sum_3_whole_months_month_end', 'sum_3_whole_months_month_end', 'n_sum_3_whole_months_month_end'} | {f'rank_{p}_day_close' for p in ('all', 'cs', 'etf', 'unlev')}, add
p = e['provenance']; p['producer'] = rep(p['producer'], ' Rank null = not in the pool', " day_close = the date's own c * v, ranked in those pools and in unlev (every ticker except the levinv_etfs_splice_v1 names, ranked after they are removed; null before 2016-11-01). rank_all_day and rank_cs_day = rank by the date's volume x VWAP, close where the vendor gives no VWAP; the VWAPs of 2015-12 to 2026-12-24 were fetched on 2026-12-25, so a later vendor correction is in them. sum_3_whole_months_month_end = c * v summed over the last three whole calendar months (3/4 of their sessions needed), fixed on the last session of the month and held to the next; rank_csadr_ = its rank among types CS and ADRC. Rank null = not in the pool")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
