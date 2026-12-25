#!/usr/bin/env python3
"""stage-new5: new entries for the desk strategies (Ben #quantum-navigator 12-25 11:14; owner quantum-data, plan:P20). REGISTRY = live registry dir, QF_PIPELINE = qf-data pipeline dir, ONLY = names (comma), VIN = root of the
parquet files (default the live vintages). Writes registry_v0.json, catalog.json, entries_to_sign.tsv beside this file; adds entries only, every other entry keeps its hash."""
import copy, json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.environ['REGISTRY']; ONLY = os.environ.get('ONLY', '').split(',') if os.environ.get('ONLY') else None; VIN = os.environ.get('VIN', '/mnt/db/quantum/qf-data/vintages'); FROM = '2026-12-28'
live = json.load(open(f'{R}/registry_v0.json')); ds = live['datasets']; al = dict(live.get('aliases') or {}); old = {d['name']: Q.entry_sha256(d) for d in ds}; tpl = next(d for d in ds if d['name'] == 'dollar_volume_rank_pit_v1'); cat = json.load(open(f'{R}/catalog.json'))
TY = {'timestamp[us]': 'timestamp[us]', 'timestamp[ns]': 'timestamp_ns', 'timestamp[ns, tz=UTC]': 'timestamp_ns_utc', 'timestamp[us, tz=UTC]': 'timestamp_us_utc', 'string': 'string', 'large_string': 'string', 'double': 'float64', 'int64': 'int64', 'int32': 'int32', 'bool': 'bool'}
P = '2099-01-01T00:00:00Z'; RS = 'quantum-data crates/qf-data/pipeline/refdata-scripts/'
N = json.load(open(f'{G}/entries.json'))
for n, c in N.items():
    if ONLY and n not in ONLY: continue
    assert n not in old, n; f = f"{VIN}/{c['dir']}/{n}.parquet"; sc = {x.name: TY[str(x.type)] for x in pq.read_schema(f)}; assert set(c['key']) <= set(sc), n
    e = copy.deepcopy(tpl); e.update(name=n, owner='quantum-data', schema=sc, key=c['key'], event_time_col=c['ev'], pit_from=c['pit'], provenance={'kind': 'derived_asof', 'producer': RS + c['prod'], 'inputs': c['inputs']}, planted_future={'key': c['pk']})
    miss = [i for i in c['inputs'] if i not in old and i not in N and i != 'us_stocks_sip/minute_aggs_v1']; assert not miss, (n, 'unknown inputs', miss)
    e['revisions'] = {'class': 'versioned', 'from': FROM}; e['stamping'] = {'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': c['key']}; e['storage']['location'] = f'/mnt/db/quantum/qf-data/asof/{n}'
    e['frontier'] = {'kind': 'schedule', 'schedule': c['sched'], 'expected_gap_days': c['gap']}; e['market_wide_reason'] = 'one table for the whole market; the reader filters by its key columns'; ds.append(e)
    assert n not in {x['name'] for x in cat['datasets']}, n; cat['datasets'].append({'name': n, 'path': f, 'owner': 'quantum-data', 'asof_cadence': 'minute', 'avail_col': 'available_at', 'description': c['desc'], 'range_col': c['ev'] if c['ev'] in ('date', 'cohort_date') else 'date', 'refresh': c['sched'], 'builder': 'quantum-feed ' + RS[13:] + c['prod'].split(':')[0]})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}; Q.validate(out); assert all(old[d['name']] == Q.entry_sha256(d) for d in ds if d['name'] in old)
json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False); json.dump(cat, open(f'{G}/catalog.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n'); [fh.write(f"{d['name']}\t{Q.entry_sha256(d)}\tnew\n") for d in ds if d['name'] not in old]
print('gen', out['generation'], len(ds)); print(open(f'{G}/entries_to_sign.tsv').read())
