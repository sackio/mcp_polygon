#!/usr/bin/env python3
"""stage-bzk: benzinga_earnings_vintages_v1 + earnings_calendar_pit_v1 provenance.kind computed -> fact (quantum-data 55387583).
Gen 6e57f857 made both stamp_trusted, but build_versions refuses stamp_trusted on kind computed (navigator 12-08), so no row before 12-11
could serve. Every payload field is Benzinga's own (vintages: the vendor rows verbatim + row_hash/baseline/capture stamps; calendar:
the vendor's ticker/date/time/status per version) and available_at = min(max(report time, vendor last_updated), landed_at) is built
only from vendor stamps and our landing: the same class as EDGAR acceptance on fundamentals_asfiled_v1 (fact, stamp_trusted).
Nothing else changes. Patched onto the live gen. plan:P20 (quantum-data/p1b5)."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for n in ('benzinga_earnings_vintages_v1', 'earnings_calendar_pit_v1'):
    d = next(x for x in ds if x['name'] == n); assert d['provenance']['kind'] == 'computed'
    d['provenance']['kind'] = 'fact'
    d['provenance']['producer'] += " KIND fact (12-11 stage-bzk, quantum-navigator 7cf780b0): vendor fields and vendor stamps only; stamp_trusted with retraction." \
        " RESIDUAL RISK ACCEPTED: a value revised after the report but before last_updated in pre-09-30 history is uncatchable; basis Ben #quantum-navigator 12-08: \"I'm inclined to allow the use of the massive rest API for things like earnings ... even if they may be revised and present some small look ahead in some cases\"."
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
