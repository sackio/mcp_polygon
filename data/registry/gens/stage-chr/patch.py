#!/usr/bin/env python3
"""stage-chr: cik_ticker_monthend_pit_v1 restated with reviewed ticker holders (new columns cik_vendor, vendor_type_raw, vendor_type, vendor_fund_name),
and NEW cik_ticker_holder_reviewed_v1, the frozen review table the builder reads. Files: gens/stage-chr/out. plan:P20"""
import copy, json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
C = 'cik_ticker_monthend_pit_v1'; N = 'cik_ticker_holder_reviewed_v1'
d = next(x for x in ds if x['name'] == C); assert 'cik_vendor' not in d['schema'] and not any(x['name'] == N for x in ds)
d['schema'].update({'cik_vendor': 'string', 'vendor_type_raw': 'string', 'vendor_type': 'string', 'vendor_fund_name': 'bool'})
d['provenance']['producer'] += (" RESTATED 2026-12-23 (in-place correction, gens/stage-chr): the holder of a reused or renamed ticker comes from " + N +
    " (1,038 reviewed rulings from SEC names and filing dates). 71,883 rows moved to another cik, 15,289 set to null, 337 filled, 2 rows added; cik_basis 'reviewed_holder' "
    "marks them. A reviewed holder also has to pass the builder's own test (an operating filing by the snap), so a successor cik is never put on months before it filed; "
    "13 tickers whose holder filed only non-operating forms by then are exempt by name in cik_holder_review.py. The rulings were made on 2026-12-23 and apply to past snaps, so this is a RECORD of who held the ticker, not what anyone listed then; cik_vendor = the "
    "cik before the review. vendor_type_raw = the vendor's type on the same snap; vendor_type = it with a blank run of active months filled from the next month's type, same ticker and cik (snaps through 2026-11-30 only: "
    "those values were learned later; vendor_type_raw keeps the blank); vendor_fund_name = the vendor's name reads as a fund.")
h = copy.deepcopy(d); h['name'] = N
h['schema'] = {'action': 'string', 'ticker': 'string', 'cik': 'string', 'snap_from': 'string', 'snap_to': 'string', 'cik_new': 'string', 'why': 'string',
               'source_list': 'string', 'rule_id': 'string', 'reviewed_by': 'string', 'reviewed_at': 'timestamp_ns_utc'}
h['key'] = ['rule_id']; h['event_time_col'] = 'reviewed_at'
h['stamping'] = {'asof_cadence': 'minute', 'avail_col': 'reviewed_at'}; h['frontier'] = {'kind': 'schedule', 'expected_gap_days': 400}
h['revisions'] = {'class': 'immutable'}; h['pit_from'] = '2026-12-23'
h['provenance'] = {'kind': 'fact', 'producer': 'gens/stage-chr/holder_table.py: the frozen review of which cik held a ticker (action keep | move | blank | fill | add; snap_from..snap_to the months '
    'it covers, 0001-01-01 / 9999-12-31 = open; cik null = nobody was recorded as holding it; rule_id = ticker|cik|snap_from|action). Input of ' + C + '. Reviewed 2026-12-23, so a read before that date answers nothing. A new review is a new dataset version, never an edit.'}
h['planted_future'] = {'key': {'rule_id': '__planted__'}}
h['value_kind'] = {'cik': 'integer'}; h['storage'] = dict(d['storage'], glob=N + '.parquet'); h['source'] = {'endpoint': None, 'lane': None, 'class': 'derived'}
ds.insert(ds.index(d), h)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
