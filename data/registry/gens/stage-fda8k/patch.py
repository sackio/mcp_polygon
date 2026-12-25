#!/usr/bin/env python3
"""stage-fda8k: fda_approval_8k_pit_v1 for the 8-K variant of strategy 9500040 (quantum-navigator 1ed82df0; Ben #quantum-navigator 12-25 11:14; owner quantum-data, plan:P20). New entry only.
BASE env = registry to apply on (default live); OUT env = where the parquet is."""
import copy, json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.environ.get('REGISTRY') or os.path.dirname(os.path.dirname(G)); FROM = os.environ.get('FROM', '2026-12-28')
OUT = os.environ.get('OUT') or f'{G}/out'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); tpl = next(d for d in ds if d['name'] == 'dollar_volume_rank_pit_v1')
TY = {'timestamp[us]': 'timestamp[us]', 'timestamp[ns]': 'timestamp_ns', 'timestamp[ns, tz=UTC]': 'timestamp_ns_utc', 'timestamp[us, tz=UTC]': 'timestamp_us_utc', 'string': 'string', 'large_string': 'string', 'double': 'float64', 'int64': 'int64', 'int32': 'int32', 'bool': 'bool'}
known = {t for d in ds for t in (d.get('schema') or {}).values()}
P = '2099-01-01T00:00:00Z'
N = {
 'fda_approval_8k_pit_v1': dict(key=['accession'], per=['accession'], ev='filed_date', pit='2022-01-03', pk={'accession': '__planted__'},
   prod='quantum-data crates/qf-data/pipeline/refdata-scripts/fda_approval_8k_pit.py: 8-K filings in which one sentence says the FDA approved a company\'s product, by a fixed rule written once on 2026-12-25 and never tuned on its errors. Of 44 filings 2025-12-23..2026-12-21 read by hand: 27 first approvals of a drug or biologic, 6 new uses, 4 devices or tests, 7 false. Text: the vendor\'s 8-K item text; press releases are not read, so an approval told only there is missing. ticker = as known at the filing. known_basis modelled = the filing store\'s time (EDGAR acceptance + 5 min, 06:10 ET when accepted overnight; the day after filing where EDGAR gives no acceptance time, accepted_at null); capture = when the daily job first held it, the morning after. ticker_hit_no = the ticker\'s nth hit since 2022-01-03: 1 does not mean its first approval ever. Why a table: the vendor serves the text by filing date, with no time it was first served, and the rule is ours.')}
for n, c in N.items():
    assert n not in old, n; sc = {f.name: TY[str(f.type)] for f in pq.read_schema(f"{OUT}/{n}.parquet")}
    print(n, len(sc), 'columns; schema types not used elsewhere:', set(sc.values()) - known)
    e = copy.deepcopy(tpl); e.update(name=n, owner='quantum-data', schema=sc, key=c['key'], event_time_col=c['ev'], pit_from=c['pit'], provenance={'kind': 'computed', 'producer': c['prod']}, planted_future={'key': c['pk']})
    e['revisions'] = {'class': 'versioned', 'from': FROM}; e['stamping'] = {'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': c['per'], 'stamp_trusted': True, 'visible_is_capture': True}; e['storage']['location'] = f'/mnt/db/quantum/qf-data/asof/{n}'
    e['frontier'] = {'kind': 'schedule', 'schedule': 'daily refresh by quantum-data', 'expected_gap_days': 5}
    e['market_wide_reason'] = 'one table for the whole market; the reader filters by its key columns'; ds.append(e)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
