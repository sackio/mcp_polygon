#!/usr/bin/env python3
"""alpaca_margin_rate_v1 (NEW) + aliases asof:MACRO:dtb3 (cash yield = 3-month T-bill, alfred_vintages_v1[series=DTB3]) and
asof:MACRO:alpaca_margin_rate: the rates qf-library cost_model hard-codes (margin 650 bps, cash 405 bps) as data
(quantum-navigator ASSIGN 12-10 a6517b1a item 4, memo 8adf009b; plan:P20). Patched onto the live gen."""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'alpaca_margin_rate_v1'; assert N not in old
ds.append(dict(name=N, publisher='massive', owner='quantum-data',
    schema={'broker': 'string', 'known_at': 'timestamp_us_utc', 'margin_rate_pct': 'float64', 'margin_bps_year': 'float64',
            'revised_date': 'string', 'parse_rule': 'string', 'doc_sha256': 'string', 'source': 'string', 'source_url': 'string'},
    key=['broker', 'known_at'], event_time_col='known_at',
    stamping={'asof_cadence': 'minute', 'avail_col': 'known_at', 'latest_per': ['broker'], 'stamp_trusted': True},
    frontier={'kind': 'schedule'}, revisions={'class': 'versioned', 'from': '2021-03-18'}, pit_from='2021-03-18',
    provenance={'kind': 'fact', 'producer': 'data/registry/builders/alpaca_margin_rate_v1.py: Alpaca Brokerage Fee Schedule PDF (files.alpaca.markets/disclosures/library/BrokFeeSched.pdf), every distinct Internet Archive capture (CDX collapse=digest) + a live fetch per run, PDFs kept in refdata/alpaca_fee_schedule_pdfs; known_at = archive capture / fetch time (proven published; the PDF Revised date is kept, not used); default margin lending rate parsed by recorded rule, a document no rule resolves is refused'},
    planted_future={'key': {'broker': '__planted__', 'known_at': '2099-01-01T00:00:00Z'}},
    stores=[{'store': 'longterm', 'retention_days': None}], modes=['live', 'replay'], mode='reference',
    storage={'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{N}'}, entity_col='broker'))
for k in ('asof:MACRO:dtb3', 'asof:MACRO:alpaca_margin_rate'): assert k not in al
al['asof:MACRO:dtb3'] = {'dataset': 'alfred_vintages_v1', 'col': 'value', 'event_col': 'date', 'ticker_col': None, 'filter': {'series': 'DTB3'}}
al['asof:MACRO:alpaca_margin_rate'] = {'dataset': N, 'col': 'margin_bps_year', 'event_col': 'known_at', 'ticker_col': None, 'filter': {'broker': 'alpaca_default'}}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
