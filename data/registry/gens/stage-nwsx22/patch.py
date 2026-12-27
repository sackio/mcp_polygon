#!/usr/bin/env python3
"""stage-nwsx22 (plan:P20). (1) nws_alerts_live_v1: rows served at our own receipt time and streamed as events; quantum-navigator 9c81cbe4, 1fa8df25 (p1o8).
stamping.captured_col received_at, revisions versioned from 2026-12-28 (rows received before that keep received_at; later rows: max(received_at, first store
build that holds them)), frontier stream, key + vtec (an alert can carry two VTEC strings for one zone). (2) NEW trades_x22_fill_v1: 24X prints missing from
the trades lane, 42 sessions; quantum-data 9377d161 (p1oi). Needs quantum-reviewer's signature and quantum-navigator's go. BASE env = registry to apply on."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); X = 'trades_x22_fill_v1'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
n = next(d for d in ds if d['name'] == 'nws_alerts_live_v1'); assert n['key'] == ['alert_id', 'ugc'] and 'captured_col' not in n['stamping'] and X not in old
n['key'] = ['alert_id', 'vtec', 'ugc']; n['planted_future']['key']['vtec'] = '__planted__'
n['stamping']['captured_col'] = 'received_at'; n['frontier'] = {'kind': 'stream', 'expected_gap_days': 5}
n['revisions'] = {'class': 'versioned', 'from': '2026-12-28'}
n['provenance'] = {'kind': 'fact', 'producer': "data/registry/builders/nws_alerts_live.py: api.weather.gov/alerts/active polled every minute since 2026-10-29 01:37Z, one row per (alert_id, vtec, ugc) at first sight; received_at = our clock after the response. sent = NWS's issue time (median 66 s before received_at, 99% under 5 min). Each update, extension or cancel is its own alert_id. backfill = true: 20 rows already active on the first poll. An alert issued and ended while the poller was down is missing. The store is rebuilt every 5 minutes when rows were added (CronJob quantum-feed/massive-nws-store)."}
t = next(d for d in ds if d['name'] == 'trades')
C = '/mnt/server4_store/zquantum/qf-data/corrections/us_stocks_sip/trades_x22_fill_v1'
x = {'name': X, 'publisher': 'massive', 'owner': 'quantum-data',
     'schema': {**{k: v for k, v in t['schema'].items()}, 'size': 'int64', 'trf_id': 'int64', 'available_at': 'int64', 'fetched_at': 'timestamp_us_utc'},
     'key': ['ticker', 'sequence_number', 'sip_timestamp'], 'event_time_col': 'sip_timestamp',
     'stamping': {'asof_cadence': 'minute', 'avail_col': 'available_at', 'avail_unit': 'ns'}, 'frontier': {'kind': 'schedule', 'schedule': 'static: 42 sessions fetched once, 2026-12-27'},
     'revisions': {'class': 'immutable'}, 'pit_from': '2025-10-23',
     'provenance': {'kind': 'fact', 'producer': "quantum-feed@1d2a76d5c crates/qf-data/pipeline/ingest/x22_fill.py, x22_all.sh: exchange-22 (24X) prints that the vendor's trades flatfile lacks, 42 sessions 2025-10-23..2025-12-22, 3,055,679 rows, from Massive REST /v3/trades on 2026-12-27 (fetched_at). Only the missing prints: add them to the trades lane, never read them alone. available_at = sip_timestamp + 0.6 s, the delay the store gives every trade: these prints were on the tape live, the flatfile dropped them."},
     'planted_future': {'key': {'ticker': '__planted__', 'sequence_number': 0, 'sip_timestamp': 4070908800000000000}}, 'stores': [{'store': 'longterm', 'retention_days': None}],
     'modes': ['replay'], 'mode': 'reference', 'storage': {'format': 'file', 'location': C, 'glob': '<DAY>.parquet'}, 'entity_col': 'ticker',
     'source': {'endpoint': '/v3/trades/{ticker}', 'lane': None, 'class': 'vendor_rest'}}
ds.append(x)
rows = [(d['name'], Q.entry_sha256(d), 'changed' if d['name'] in old else 'new') for d in ds if Q.entry_sha256(d) != old.get(d['name'])]; assert {r[0] for r in rows} == {X, n['name']}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
