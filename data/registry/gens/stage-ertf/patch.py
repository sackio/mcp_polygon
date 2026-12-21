#!/usr/bin/env python3
"""stage-ertf r2 (after quantum-reviewer REFUSED 47a62a99): earnings_release_arrivals_v1 NEW, navigator grant 979f4d92, in the store, for Ben's earnings reverse sniff (#quantum-navigator 2026-12-21
15:57 ET; quantum-data ASSIGN a2c29eb5). plan:P20
  source data/refdata/earnings_release_first_time_v1.parquet (builders/earnings_release_first_time.py, rebuilt Mon-Fri 08:10 ET,
  daily captures in refdata/_snapshots since 2026-11). Key [ticker, report_date], latest_per the same, event_time earliest_at.
  FOR THE REVIEWER: stamp_trusted. available_at = earliest_at = min(EDGAR 8-K item 2.02 acceptance, Benzinga published_at,
  wire published_at): each a public time stamped by its publisher, not a time we inferred. Without it the store floors every row
  at the first capture (2026-11) and the 2024-2026 events the sniff samples are invisible. Known bias: a vendor published_at can
  lead our own receipt (NVDA 2026-11-17: wire 21:20:00Z, our wire_first_seen_at 21:21:38Z); wire_first_seen_at is in the row."""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'earnings_release_arrivals_v1'
assert N not in old
SRC = f'/mnt/nas/data/code/forks/mcp_polygon/data/refdata/{N}.parquet'
T = 'timestamp_ns_utc'
SCHEMA = {'ticker': 'string', 'report_date': 'string', 'acc_202_at': T, 'acc_202_accession': 'string', 'bz_sched_time_et': 'string',
          'bz_first_at': T, 'bz_title': 'string', 'wire_first_at': T, 'wire_first_seen_at': T, 'wire_source': 'string',
          'wire_title': 'string', 'earliest_at': T, 'earliest_src': 'string', 'bz_lag_vs_earliest_s': 'double', 'available_at': T}
import pyarrow.parquet as pq
assert pq.read_schema(SRC).names == list(SCHEMA), pq.read_schema(SRC).names
e = copy.deepcopy(next(d for d in ds if d['name'] == 'universe_rules_v1'))
for k in ('entity_col', 'value_kind', 'market_wide', 'params'): e.pop(k, None)
e.update(name=N, owner='massive', schema=SCHEMA, key=['ticker', 'report_date', 'available_at'], event_time_col='earliest_at', entity_col='ticker',
         stamping={'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': ['ticker', 'report_date'], 'stamp_trusted': True},
         frontier={'kind': 'schedule', 'schedule': 'Mon-Fri 08:10 America/New_York (builders/earnings_release_first_time.py)'},
         revisions={'class': 'revisable'}, pit_from='2022-01-03', modes=['live', 'replay'],
         provenance={'kind': 'fact', 'producer': (
             'data/registry/builders/earnings_release_arrivals.py over earnings_release_first_time_v1 (builders/earnings_release_first_time.py): one VERSION per source arrival per (ticker, report_date ET), each carrying only the fields of sources public by its available_at (quantum-reviewer 47a62a99 rule 3); earliest_at/earliest_src = the first arrival, bz_lag_vs_earliest_s from the Benzinga arrival. acc_202_at = EDGAR acceptance '
             'of the 8-K item 2.02 (sec_filing_events_v2; ticker = the filing\'s own, else the PIT cik_ticker_map); bz_first_at = first '
             'Benzinga headline that ET day titled like a result print (benzinga_news_headlines_v2); wire_first_at = first GlobeNewswire/'
             'PR Newswire/Business Wire result item (mind news_articles published_at; wire_first_seen_at = mind ingested_at). '
             'available_at = that arrival\'s own time (wire_first_seen_at = our receipt is its own version). FACT + stamp_trusted as levinv_etfs_asof_v1 (navigator 4f96253f): every stamp is the publisher\'s own public time for that row (EDGAR acceptance, Benzinga/wire published_at), the row selection is a match on the same row; never the capture time. TRAPS: wire times only from '
             '2026-09-28 (PRN), 10-06 (GNW), 11-02 (BW), so before that earliest_at is an upper bound; Benzinga print filter is a title '
             'regex (misses and false hits possible); a 23:5x ET release whose 8-K lands after midnight is two rows; ~5% of 2.02 filings '
             'with no resolvable ticker are dropped; publisher times can lead our receipt (wire_first_seen_at). A rebuild can move '
             'earliest_at earlier when a later-arriving source has an earlier time (revisable).')},
         planted_future={'key': {'ticker': '__planted__', 'report_date': '2099-01-01', 'available_at': '2099-01-01T00:00:00Z'}},
         storage={'format': 'file', 'location': os.path.dirname(SRC), 'glob': os.path.basename(SRC)},
         source={'endpoint': None, 'lane': None, 'class': 'derived'})
ds.append(e); ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
