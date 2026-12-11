#!/usr/bin/env python3
"""stage-me: mind_event becomes an as-of versions store (quantum-navigator ASSIGN 12-11 21:44Z, Ben #quantum-navigator 21:44Z
"get events published with news and also mind events like identifying filings"). Was: stream at mind's replay door, market_wide,
schema {id, extracted_at, relay_received_unix_ns}, so qf-store refused it (no versions table) and a book could not tell ticker or kind.
Now (v2, mind 12-11 21:54Z source): rows from mind's export /mnt/nas/data/code/mind/data/exports/mind_event/date=D.parquet, decoded by
mind from our relay dump mind_events_v1 (type=event), one row per mind_event_id with the earliest relay stamp.
  key mind_event_id  explode tickers -> ticker, entity_col ticker (empty list = unresolved/market-wide, kept with ticker null)
  event_time extracted_at  available_at = relay_received_unix_ns (our relay's receipt, minute cadence)  immutable  pit_from 2026-11-12. Patched onto the live gen. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); sys.path.insert(0, R)
import registry_v0 as RV
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
SCHEMA = {'mind_event_id': 'string', 'event_id': 'int64', 'tickers': 'list<element: string>', 'ticker_via': 'string', 'kind': 'string',
          'source': 'string', 'form_type': 'string', 'items': 'string', 'direction': 'int8', 'amount': 'float64', 'price_target': 'float64',
          'resolvable': 'bool', 'horizon_end': 'string', 'summary': 'string', 'title': 'string', 'url': 'string', 'ref_id': 'string',
          'model': 'string', 'extraction_pass': 'string', 'occurred_at': 'timestamp_ns_utc', 'observed_at': 'timestamp_ns_utc',
          'extracted_at': 'timestamp_ns_utc', 'relay_received_unix_ns': 'timestamp_ns_utc'}
SRC = '/mnt/nas/data/code/mind/data/exports/mind_event'
import pyarrow.parquet as pq, glob
got = pq.read_schema(sorted(glob.glob(f'{SRC}/date=*.parquet'))[0]).names
assert got == list(SCHEMA), got
e = next(d for d in ds if d['name'] == 'mind_event')
e.update(key=['mind_event_id'], event_time_col='extracted_at', schema=SCHEMA, explode={'col': 'tickers', 'as': 'ticker'}, entity_col='ticker', value_kind={},
         stamping={'asof_cadence': 'minute', 'avail_col': 'relay_received_unix_ns'},
         frontier={'kind': 'schedule', 'schedule': 'mind server3 cron 06:40 and 20:40 ET (after massive-mind-events-dump); UTC day D final when date=D.parquet.done exists'},
         revisions={'class': 'immutable'}, pit_from='2026-11-12', mode='event', modes=['live', 'replay'],
         storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/mind_event'},
         provenance={'kind': 'fact', 'producer': f'mind export {SRC}/date=*.parquet (mind decodes massive relay dump mind_events_v1 type=event; one row per mind_event_id, earliest relay stamp); kind = event type; direction int8 +1/-1/0; empty tickers = unresolved or market-wide'},
         source={'endpoint': None, 'lane': None, 'class': 'third_party'},
         planted_future={'key': {'mind_event_id': '__planted__'}})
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
