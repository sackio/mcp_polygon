#!/usr/bin/env python3
"""russell_recon_dates_v1 (NEW) + alias event:russell_recon: Russell US indexes reconstitution dates as data, replacing tradedesk
flows/src/book_russell_recon.py `recon(y)` = last Friday of June (quantum-navigator ASSIGN 12-10 0e4bb79f, quantum-data/p1g4,
memo 8adf009b; plan:P20). Includes the first semi-annual (December 2026) recon. Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'russell_recon_dates_v1'; assert N not in old
ds.append(dict(name=N, publisher='massive', owner='quantum-data',
    schema={'recon_date': 'string', 'cycle': 'string', 'rank_day': 'string', 'known_at': 'timestamp_us_utc', 'known_basis': 'string', 'source': 'string'},
    key=['recon_date', 'known_at'], event_time_col='known_at',
    stamping={'asof_cadence': 'minute', 'avail_col': 'known_at', 'latest_per': ['recon_date'], 'stamp_trusted': True},
    frontier={'kind': 'schedule'}, revisions={'class': 'versioned', 'from': '2019-03-01'}, pit_from='2019-03-01',
    provenance={'kind': 'fact', 'producer': 'data/registry/builders/russell_recon_dates_v1.py: only dates read on an FTSE Russell / LSEG schedule press release (2019, 2020, 2022, 2023, June + December 2026); recon_date = changes effective after the US close; known_at = release day 23:59 ET; rank_day as released. Not derived from a rule (2023 = June 23, not the last Friday); years without a read release have no row'},
    planted_future={'key': {'recon_date': '__planted__', 'known_at': '2099-01-01T00:00:00Z'}},
    stores=[{'store': 'longterm', 'retention_days': None}], modes=['live', 'replay'], mode='reference',
    storage={'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{N}'}, entity_col='recon_date'))
assert 'event:russell_recon' not in al
al['event:russell_recon'] = {'dataset': N, 'col': 'recon_date', 'event_col': 'recon_date', 'ticker_col': None, 'note': 'effective after the US close of recon_date; two cycles a year from 2026 (june, december)'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
