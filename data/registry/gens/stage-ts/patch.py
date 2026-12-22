#!/usr/bin/env python3
"""stage-ts: (1) dollar_volume_rank_pit_v1 + type_basis (navigator a500a93e): a NULL listing type is filled from the ticker's next
typed snap when that row is the same listing (same composite FIGI; no FIGI -> same CIK), type_basis filled_next_snap; a reused ticker
stays UNKNOWN (type_basis none); typed rows type_basis snap. (2) crypto_usd_daily_all_pit_v1 provenance text = the file's stamps
(quantum-reviewer bc6aad39). (3) new crypto_utc_sessions_v1, shaped like quad_witching_v1 (quantum-data 1dff28fb, navigator a8175288).
plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('43469f85be19'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'dollar_volume_rank_pit_v1'); assert 'type_basis' not in e['schema']
e['schema'] = dict(e['schema'], type_basis='string')
e['provenance'] = dict(e['provenance'], producer=e['provenance']['producer'] + (
    "; NULL type filled from the ticker's next typed snap of the same listing (same composite FIGI, else CIK), type_basis "
    "filled_next_snap (lookahead on the listing type only; navigator a500a93e); reused ticker -> UNKNOWN, type_basis none; typed -> snap"))
c = next(d for d in ds if d['name'] == 'crypto_usd_daily_all_pit_v1')
c['provenance'] = {'kind': c['provenance']['kind'], 'producer': (
    "quantum-data refdata-scripts/restamp_pit_v1.py (republished nightly by qd-pit-v1-nightly) -> /mnt/nas/data/quantum/refdata/"
    "crypto_usd_daily_all_pit_v1.parquet: every row stamped available_utc = D+1 00:00Z, the UTC bar close (zero latency; captured "
    "later, e.g. the 12-19 bars at 12-20 14:51Z); class revisable (quantum-reviewer bc6aad39)")}
assert not any(d['name'] == 'crypto_utc_sessions_v1' for d in ds)
ds.append({'name': 'crypto_utc_sessions_v1', 'publisher': 'massive', 'owner': 'quantum-data',
    'schema': {'date': 'string', 'session_type': 'string', 'holiday_name': 'string', 'half_day': 'bool', 'open_ns': 'int64', 'close_ns': 'int64',
               'open_min': 'int64', 'close_min': 'int64', 'tdow': 'int64', 'basis': 'string', 'visible_utc': 'int64'},
    'key': ['date'], 'event_time_col': 'date', 'stamping': {'asof_cadence': 'minute', 'avail_col': 'visible_utc', 'latest_per': ['date']},
    'frontier': {'kind': 'schedule', 'schedule': 'manual: quantum-data re-run'}, 'revisions': {'class': 'versioned', 'from': '2026-12-22'},
    'pit_from': '2013-01-01',
    'provenance': {'kind': 'computed', 'producer': "quantum-feed refdata-scripts/event_calendars.py --only crypto_utc_sessions "
        "(sackio/quantum-feed@135b03680): one row per UTC day 2013-01-01..2030-12-31; crypto never closes, so open_ns = D 00:00Z, "
        "close_ns = D+1 00:00Z; basis rule_utc_day, visible 2009-01-03. File /mnt/nas/data/quantum/refdata/crypto_utc_sessions_v1/"
        "crypto_utc_sessions_v1.parquet (sha256 ca0a6c0ed7514d90..., 6,574 rows)."},
    'planted_future': {'key': {'date': '2099-01-01'}}, 'stores': [{'store': 'longterm', 'retention_days': None}],
    'modes': ['live', 'replay'], 'mode': 'reference',
    'storage': {'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/crypto_utc_sessions_v1'},
    'market_wide': True, 'source': {'endpoint': None, 'lane': None, 'class': 'derived'}})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
