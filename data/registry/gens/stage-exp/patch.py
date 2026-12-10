#!/usr/bin/env python3
"""options_expiry_calendar_v1 (NEW) + alias asof:REF:option_expiry_type: every listed-option expiry date with its type, as data,
replacing qf-library's third-Friday rule (options/chain.rs third_friday, signal/calendar.rs opex_dates) (quantum-navigator a6517b1a
item 2, memo 8adf009b; plan:P20). Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'options_expiry_calendar_v1'; assert N not in old
ds.append(dict(name=N, publisher='massive', owner='quantum-data',
    schema={'expiry': 'string', 'last_trade_date': 'string', 'expiry_type': 'string', 'triple_witching': 'bool', 'weekday': 'int64',
            'first_seen': 'string', 'n_roots_first_seen': 'int64', 'known_at': 'timestamp_us_utc'},
    key=['expiry', 'known_at'], event_time_col='known_at',
    stamping={'asof_cadence': 'minute', 'avail_col': 'known_at', 'latest_per': ['expiry'], 'stamp_trusted': True},
    frontier={'kind': 'schedule'}, revisions={'class': 'versioned', 'from': '2014-06-02'}, pit_from='2014-06-02',
    provenance={'kind': 'fact', 'producer': 'data/registry/builders/options_expiry_calendar_v1.py: first OPRA day_aggs_v1 print of each expiry (ticker column; parse noise before the trade day or >7y after it never sets first_seen), known_at = that day 16:15 ET; type classified against us_equity_rth_sessions_v2 as visible at known_at and re-versioned at each calendar version (closure notices); Saturday-dated pre-2015 monthlies -> the Friday'},
    planted_future={'key': {'expiry': '2099-01-01', 'known_at': '2099-01-01T00:00:00Z'}},
    stores=[{'store': 'longterm', 'retention_days': None}], modes=['live', 'replay'], mode='reference',
    storage={'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{N}'}, market_wide=True,
    market_wide_reason='one row per expiry date across all OPRA roots; a root-level chain is the OPRA data itself'))
assert 'asof:REF:option_expiry_type' not in al
al['asof:REF:option_expiry_type'] = {'dataset': N, 'col': 'expiry_type', 'event_col': 'expiry', 'ticker_col': None}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
