#!/usr/bin/env python3
"""Signed gen (12-08, quantum-navigator rule (B), massive/p0ls, plan:P20): sponsor_ticker_map_pit_v1 rebuilt at mcp_polygon@01abd79 on EX-21 stamps at EDGAR dissemination (6f29d2a, quantum-reviewer 449789f) (Exhibit 21
second signal: a medium/low prefix string maps only on a subsidiary the candidate cik listed in a 10-K EX-21 accepted <= the snap as-of; FDA
sponsor_name 20-char cut read from meta field_limits) + sec_exhibit21_pit_v1 NEW (the EX-21 lists, stamped at EDGAR dissemination).
Env PIT_FROM (sponsor, first known_at), X21_FROM (first EX-21 acceptance)."""
import json, os, re, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = [d for d in live['datasets'] if d['name'] != 'sec_exhibit21_pit_v1']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
d = by['sponsor_ticker_map_pit_v1']; PF = os.environ['PIT_FROM']; XF = os.environ['X21_FROM']
d['pit_from'] = PF; d['revisions'] = {'class': 'versioned', 'from': PF}
p = re.sub(r'mcp_polygon@[0-9a-f]+', 'mcp_polygon@01abd79', d['provenance']['producer']).split('; exhibit21')[0]
d['provenance']['producer'] = p + '; exhibit21: a medium/low prefix string maps (match_type exhibit21_subsidiary, medium) only when it names a subsidiary the candidate cik listed in a 10-K EX-21 public (EDGAR dissemination) at or before the snap as-of (sec_exhibit21_pit_v1); FDA sponsor_name cut at 20 (meta field_limits) matches as a prefix'
ds.append({'name': 'sec_exhibit21_pit_v1', 'publisher': 'massive', 'owner': 'massive',
    'schema': {'cik': 'string', 'accession': 'string', 'form': 'string', 'filing_date': 'string', 'available_at': 'timestamp_ns_utc',
               'exhibit': 'string', 'doc_url': 'string', 'subsidiary_raw': 'string', 'subsidiary': 'string'},
    'key': ['cik', 'accession', 'subsidiary'], 'event_time_col': 'filing_date',
    'stamping': {'asof_cadence': 'minute', 'avail_col': 'available_at', 'avail_unit': 'ns', 'latest_per': ['cik', 'accession', 'subsidiary']},
    'frontier': {'kind': 'schedule', 'schedule': 'one-off 2026-12-08 (builders/sec_exhibit21_pit.py, Job massive-sec-exhibit21-pit); rebuild on demand'},
    'revisions': {'class': 'immutable', 'from': XF}, 'pit_from': XF,
    'provenance': {'kind': 'fact', 'producer': 'massive builders/sec_exhibit21_pit.py (mcp_polygon@6f29d2a): SEC EDGAR 10-K/10-K405/10-KT (+/A) index pages and EX-21 exhibits; available_at = EDGAR dissemination: acceptance if before 17:30 ET on an SEC business day (weekday, not a US federal holiday), else 06:00 ET next SEC business day; universe = ciks at medium/low confidence in any sponsor_ticker_map capture (672; 511 with an EX-21); names parsed from HTML/text, headers and footnotes can leak into subsidiary_raw'},
    'planted_future': {'key': {'cik': '__planted__', 'accession': '__planted__', 'subsidiary': '__planted__'}},
    'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live', 'replay'],
    'mode': 'reference', 'storage': {'format': 'file', 'location': '/mnt/nas/data/code/forks/mcp_polygon/data/refdata', 'glob': 'sec_exhibit21_pit_v1.parquet'},
    'market_wide': True, 'market_wide_reason': 'filer-level reference (subsidiary lists keyed by cik), not per-ticker'})
# earnings_ah_panel_v1 append-only (quantum-data p0jt; builder quantum-feed@d4829a51a): one version per (ticker, report_date, computed_at),
# computed_at = build time (rows before 12-08: max(landed_at, spread_landed_at)). Every row stamped <= each of the 4 captures (12-06T10:18Z ..
# 12-08T23:17Z) is present in that capture (0 absent); nothing before the first capture can be checked, so pit_from = the first whole day after it (2026-12-07).
e = by['earnings_ah_panel_v1']; EF = os.environ['EAH_FROM']
e['schema']['computed_at'] = 'timestamp_ns_utc'; e['key'] = ['ticker', 'report_date', 'computed_at']
e['stamping']['avail_col'] = 'computed_at'; e['stamping']['latest_per'] = ['ticker', 'report_date']
e['pit_from'] = EF; e['revisions'] = {'class': 'versioned', 'from': EF}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
