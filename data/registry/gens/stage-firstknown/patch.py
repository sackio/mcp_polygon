#!/usr/bin/env python3
"""stage-firstknown: three tables for the trade desks' strategies (quantum-navigator 57e18fe3, 50d6d9d9, 9a3ba46d; Ben #quantum-navigator 12-25 11:14; owner quantum-data, plan:P20):
openfda_first_approvals_pit_v1, cleveland_nowcast_pit_v1, occ_options_volume_pit_v1 (builders/first_known_pit.py).
New entries only. revisions.from (FROM env) = the first day the refresh job keeps them current: earlier rows at their own available_at, later rows at the build floor.
Schemas are read from the files. BASE env = registry to apply on (default live)."""
import copy, json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); FROM = os.environ.get('FROM', '2026-12-28')
OUT = os.environ.get('OUT') or f'{G}/out'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); tpl = next(d for d in ds if d['name'] == 'dollar_volume_rank_pit_v1')
TY = {'timestamp[us]': 'timestamp[us]', 'timestamp[ns]': 'timestamp_ns', 'timestamp[ns, tz=UTC]': 'timestamp_ns_utc', 'timestamp[us, tz=UTC]': 'timestamp_us_utc', 'string': 'string', 'large_string': 'string', 'double': 'float64', 'int64': 'int64', 'int32': 'int32', 'bool': 'bool'}
known = {t for d in ds for t in (d.get('schema') or {}).values()}
P = '2099-01-01T00:00:00Z'
N = {
 'openfda_first_approvals_pit_v1': dict(f='stage-firstknown', key=['application_number'], per=['application_number'], ev='submission_status_date', pit='1939-02-09', inputs=['openfda_drug_submissions', 'sponsor_ticker_map_pit_v1'], pk={'application_number': '__planted__'},
   prod='data/registry/builders/first_known_pit.py: Drugs@FDA original approvals (ORIG, AP), one per application. known_basis capture = first held by our daily capture; assumed = action date + 14 days 00:00 ET. openFDA lists approvals late (100 of 102 since 2026-11 within 13.3 days, 2 at 322 and 3,328 days): about 2% of the assumed rows may have been listed much later, and nothing says which. Payload = the first capture that held the row; a later change stays out. On assumed rows sponsor_name, ticker, ticker_confidence, marketing_status and application_docs_date are null, because the source overwrites them. ticker (capture rows) = the sponsor\'s listed US issuer as known then, null when none or several. Sources: refdata openfda_drug_submissions and its captures, sponsor_ticker_map_pit_v1. Why a table: openFDA answers with today\'s list and not when each approval was listed.'),
 'cleveland_nowcast_pit_v1': dict(f='stage-firstknown', key=['series', 'ref_month', 'asof_date'], per=['series', 'ref_month', 'asof_date'], ev='asof_date', pit='2013-08-20', inputs=['cleveland_nowcast'], pk={'series': '__planted__', 'ref_month': P, 'asof_date': P},
   prod='data/registry/builders/first_known_pit.py: Cleveland Fed inflation nowcast. known_basis capture = our first capture of the value (from 2026-10-16); modelled_backcast = asof_date before 2014-04-01, before the site carried daily estimates (early 2014): nobody could read those that day; assumed = asof_date 23:59 ET (two Wayback copies, 2026-03-25 and 2026-11-11, match every value and already hold the previous day). Why a table: the Cleveland Fed serves one current file and takes no as-of request.'),
 'occ_options_volume_pit_v1': dict(f='stage-firstknown', key=['underlying', 'date', 'available_at'], per=['underlying', 'date'], ev='date', pit='2024-10-15', inputs=['occ_options_volume'], pk={'underlying': '__planted__', 'date': P, 'available_at': P},
   prod='data/registry/builders/first_known_pit.py: OCC option volume, the 500 most active underlyings a day only: a missing row is not zero volume. A restated day is a later row. known_basis capture = our first capture (from 2026-10-17); assumed = the next day 07:30 ET (values not checked against another source before 2026-10-16). Why a table: the rows and their times are our own captures.')}
for n, c in N.items():
    assert n not in old, n; sc = {f.name: TY[str(f.type)] for f in pq.read_schema(f"{OUT}/{n}.parquet")}
    print(n, len(sc), 'columns; schema types not used elsewhere:', set(sc.values()) - known)
    e = copy.deepcopy(tpl); e.update(name=n, owner='quantum-data', schema=sc, key=c['key'], event_time_col=c['ev'], pit_from=c['pit'], provenance={'kind': 'computed' if n.startswith('openfda') else 'fact', 'producer': c['prod']}, planted_future={'key': c['pk']})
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
