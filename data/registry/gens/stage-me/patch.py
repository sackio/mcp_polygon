#!/usr/bin/env python3
"""stage-me: mind_event becomes an as-of versions store (quantum-navigator ASSIGN 12-11 21:44Z, Ben #quantum-navigator 21:44Z
"get events published with news and also mind events like identifying filings"). Was: stream at mind's replay door, market_wide,
schema {id, extracted_at, relay_received_unix_ns}, so qf-store refused it (no versions table) and a book could not tell ticker or kind.
Now: rows from /mnt/overflow/massive/mind_event_v2/date=D.parquet (builders/mind_event_flat.py over our own relay dump mind_events_v1),
one row per (event id, ticker); event_type is the kind; numeric amount/price/price_target/shares/value from the event's fields.
  key (id, ticker)  entity_col ticker (null = event with no resolved ticker)  event_time extracted_at
  available_at = relay_received_unix_ns (our relay's receipt of the event, ns; minute cadence)  immutable (first receipt of an id wins)
  pit_from 2026-11-12 (dump starts 2026-11-11 partial). Patched onto the live gen. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); sys.path.insert(0, R)
import registry_v0 as RV
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
SCHEMA = {'id': 'int64', 'ticker': 'string', 'event_type': 'string', 'source': 'string', 'subject': 'string', 'subject_kind': 'string',
          'ref_id': 'string', 'title': 'string', 'summary': 'string', 'url': 'string', 'model': 'string', 'extraction_pass': 'string',
          'prompt_version': 'int64', 'occurred_at': 'timestamp_us_utc', 'observed_at': 'timestamp_us_utc', 'extracted_at': 'timestamp_us_utc',
          'seen_at': 'timestamp_us_utc', 'horizon_end': 'string', 'resolvable': 'bool', 'direction': 'string', 'action': 'string',
          'metric': 'string', 'form_type': 'string', 'amount': 'float64', 'price': 'float64', 'price_target': 'float64', 'shares': 'float64',
          'value': 'float64', 'fields_json': 'string', 'relay_received_unix_ns': 'int64', 'stream_seq': 'int64'}
import pyarrow.parquet as pq, glob
got = pq.read_schema(sorted(glob.glob('/mnt/overflow/massive/mind_event_v2/date=*.parquet'))[0]).names
assert got == list(SCHEMA), got
e = next(d for d in ds if d['name'] == 'mind_event')
e.update(key=['id', 'ticker'], event_time_col='extracted_at', schema=SCHEMA, entity_col='ticker', value_kind={},
         stamping={'asof_cadence': 'minute', 'avail_col': 'relay_received_unix_ns', 'avail_unit': 'ns'},
         frontier={'kind': 'schedule', 'schedule': 'daily after massive-mind-events-dump (20:10 ET, retry 06:10 ET); UTC day D final when mind_events_v1 date=D.parquet.done exists'},
         revisions={'class': 'immutable'}, pit_from='2026-11-12', mode='event', modes=['live', 'replay'],
         storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/mind_event'},
         provenance={'kind': 'fact', 'producer': 'data/registry/builders/mind_event_flat.py over mind_events_v1 (massive mind_relay JetStream MIND_EVENTS dump) -> /mnt/overflow/massive/mind_event_v2/date=*.parquet; payload type=event only, one row per ticker, first relay receipt per id'},
         source={'endpoint': None, 'lane': None, 'class': 'third_party'},
         planted_future={'key': {'id': 4070908800000000000, 'ticker': '__planted__'}})
e.pop('market_wide_reason', None); e.pop('market_wide', None)
ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
