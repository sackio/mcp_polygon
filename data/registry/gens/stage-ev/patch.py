#!/usr/bin/env python3
"""Signed gen (12-07, quantum-navigator 2e97dfd0; quantum-data 6779c540): 4 NEW event-calendar lanes, each event visible from
its announcement, never its occurrence. Builder quantum-feed@4fc306683 (qd/ratios-floor; publish after it is on master).
Files /mnt/nas/data/quantum/refdata/<name>/<name>.parquet; builder refuses any row visible after its own event.
No storage/mode yet (quantum-data builds versions stores after sign). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); names = {d['name'] for d in ds}
SHA = '4fc306683'; P = f'quantum-feed crates/qf-data/pipeline/refdata-scripts (event calendars) @{SHA}, job qd-evcal-1207'
def E(name, schema, key, pit_from, prov, ev='event_date'):
    return {'name': name, 'publisher': 'quantum-data', 'owner': 'quantum-data', 'schema': schema, 'key': key, 'event_time_col': ev,
            'stamping': {'asof_cadence': 'minute', 'avail_col': 'visible_utc', 'latest_per': key},
            'frontier': {'kind': 'schedule', 'schedule': 'manual: quantum-data re-run'},
            'revisions': {'class': 'versioned', 'from': '2026-12-07'}, 'pit_from': pit_from,
            'provenance': {'kind': 'computed', 'producer': f'{P}: {prov}'},
            'planted_future': {'key': {k: ('2099-01-01' if k == 'event_date' else '__planted__') for k in key}},
            'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live', 'replay']}
NEW = [
 E('quad_witching_v1', {'event_date': 'date', 'third_friday': 'date', 'moved': 'bool', 'basis': 'string', 'visible_utc': 'int64'},
   ['event_date'], '2000-01-01',
   'third Friday of Mar/Jun/Sep/Dec, moved to the prior session on an XNYS holiday. basis rule: visible 2000-01-01 00:00 ET; '
   'rule_holiday_moved_juneteenth (2026-06-18, 2027-06-17): visible 2021-06-17 (holiday enacted). visible_utc int64 ns UTC.'),
 E('ipo_events_v1', {'ticker': 'string', 'event_date': 'date', 'ipo_status': 'string', 'announced_date': 'date', 'issuer_name': 'string',
   'primary_exchange': 'string', 'security_type': 'string', 'final_issue_price': 'double', 'total_offer_size': 'double',
   'basis': 'string', 'visible_utc': 'int64'}, ['ticker', 'event_date'], '2008-12-11',
   'REBUILT @9287de188 (job qd-evcal-ipo2-1207) under reviewer fixes e85313df (a) + 570099c1: from ipos_vintages_v1 + ipos.parquet '
   '(Massive /vX/reference/ipos); event_date = listing_date; ipo_status = history ONLY (other statuses are the vendor current state, can postdate listing). EVERY row basis listing, visible '
   'listing_date 09:30 ET: outcome fields (ipo_status, final_issue_price, total_offer_size) are fixed at pricing, so no row is '
   'visible at announcement. announced_date is a plain column, never used for visibility. Survivorship: withdrawn/postponed IPOs are excluded.'),
 E('lockup_expiration_v1', {'ticker': 'string', 'event_date': 'date', 'listing_date': 'date', 'days_after_listing': 'int64',
   'basis': 'string', 'visible_utc': 'int64'}, ['ticker', 'event_date'], '2009-06-09',
   'history IPOs from ipo_events_v1; expiry = listing + 180 calendar days rolled to the next XNYS session (basis convention_180d: '
   'a convention, NOT filed lockup terms); visible listing_date 09:30 ET.'),
 E('btc_halving_v1', {'event_date': 'date', 'height': 'int64', 'next_halving_height': 'int64', 'blocks_remaining': 'int64',
   'mean_block_interval_s': 'double', 'interval_window_days': 'int64', 'expected_halving_utc': 'timestamp_ns_utc', 'basis': 'string',
   'visible_utc': 'int64'}, ['event_date'], '2009-01-27',
   'one row per UTC day D from btc_issuance_daily.blk_cnt (height = cumsum - 1): expected_halving_utc = D end + blocks_remaining x '
   'mean interval over the smallest whole-day window ending at D with >= 2016 blocks (days <= D only); visible D+1 12:00 UTC, '
   'basis modelled_daily_close. event_date is the forecast day D, not the halving.'),
]
for e in NEW: assert e['name'] not in names, e['name']; ds.append(e)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
