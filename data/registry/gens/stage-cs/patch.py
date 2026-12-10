#!/usr/bin/env python3
"""cs_universe_v1 + ticker_sector_pit_v1 (NEW): the cross-section universe (by FIGI) and the point-in-time ticker -> sector map as data
(quantum-navigator ASSIGN 12-10 a6517b1a item 3, ruling 17651631: PIT SIC for stocks, ETF stated sector, SIC-division labels; memo
8adf009b; plan:P20). Builder builders/cs_universe_sector_v1.py. Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
PROD = 'data/registry/builders/cs_universe_sector_v1.py'
COMMON = dict(publisher='massive', owner='quantum-data', frontier={'kind': 'schedule'}, revisions={'class': 'versioned', 'from': '2003-10-01'},
              pit_from='2003-10-01', stores=[{'store': 'longterm', 'retention_days': None}], modes=['live', 'replay'], mode='reference')
E = [dict(COMMON, name='cs_universe_v1',
          schema={'universe': 'string', 'figi': 'string', 'ticker': 'string', 'member': 'bool', 'available_at': 'timestamp_ns_utc', 'inputs_visible_at': 'timestamp_ns_utc'},
          key=['universe', 'figi', 'available_at'], event_time_col='available_at',
          stamping={'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': ['universe', 'figi']},
          provenance={'kind': 'derived_asof', 'inputs': ['cik_ticker_monthend_pit_v1'], 'producer': PROD + ': named universes (cs_default_25 = the qf-library DEFAULT_CS_UNIVERSE list) as FROZEN composite FIGI constants; a version per (universe, figi) at each cik_ticker_monthend_pit_v1 snap where its ticker changes, it appears or disappears; inputs_visible_at/available_at = max of the input rows (absence: the newest stamp of that snap). Gate: --cut T rebuild == stored rows visible at T, both notions'},
          planted_future={'key': {'universe': '__planted__', 'figi': '__planted__', 'available_at': '2099-01-01T00:00:00Z'}},
          storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/cs_universe_v1'}, entity_col='figi'),
     dict(COMMON, name='ticker_sector_pit_v1',
          schema={'ticker': 'string', 'cik': 'string', 'sic': 'string', 'sic_major_group': 'string', 'sic_division': 'string',
                  'etf_stated_sector': 'string', 'sector_source': 'string', 'available_at': 'timestamp_ns_utc', 'inputs_visible_at': 'timestamp_ns_utc'},
          key=['ticker', 'available_at'], event_time_col='available_at',
          stamping={'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': ['ticker']},
          provenance={'kind': 'derived_asof', 'inputs': ['cik_ticker_monthend_pit_v1', 'sic_by_cik_pit_v1'], 'producer': PROD + ': stocks = SIC of the CIK the ticker maps to (cik_ticker_monthend_pit_v1 x sic_by_cik_pit_v1), a version at each change of either, known_at = max of both available_at; SIC division per the SIC Manual; ETFs of the named universes = the fund stated sector, keyed by FIGI, from the snap the FIGI is first seen under each ticker; same-instant SIC rows of one cik: higher store seq wins. Gate: --cut T rebuild == stored rows visible at T, both notions'},
          planted_future={'key': {'ticker': '__planted__', 'available_at': '2099-01-01T00:00:00Z'}},
          storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/ticker_sector_pit_v1'}, entity_col='ticker')]
for e in E:
    assert e['name'] not in old; ds.append(e)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
