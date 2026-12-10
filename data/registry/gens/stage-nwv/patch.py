#!/usr/bin/env python3
"""nws_vtec_events: replayable (quantum-navigator 12-10 7916aae7, plan:P20); restaged after quantum-reviewer 97c80da REFUSED (late captures, fields). Keep available_at = the product release (product_id
time, else utc_prodissue): utc_issue is the event BEGIN, so issue > available_at (1.91M rows) is a watch issued ahead, not look-ahead.
status, utc_expire, utc_updated, utc_polygon_end hold the event's FINAL state (utc_updated > available_at on 2.76M of 3.42M rows):
unsafe_fields with before 9999-12-31, so visible() nulls them on every row (a book that needs them takes a forward vintaged capture).
pit_from 2010-01-01, modes live+replay. BASE = stage-nwa (nws_alerts_live_v1) so the two publish in order."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
F = ['status', 'utc_expire', 'utc_updated', 'utc_polygon_end', 'is_emergency', 'windtag', 'hailtag', 'tornadotag', 'damagetag', 'utc_polygon_begin', 'area2d']
for d in ds:
    if d['name'] == 'nws_vtec_events':
        assert d['pit_from'] is None and d['stamping']['avail_col'] == 'available_at' and 'unsafe_fields' not in d['stamping']
        d['provenance']['producer'] = 'data/registry/builders/nws_vtec_events.py (IEM watchwarn csv). available_at = product release (product_id time, else utc_prodissue); for products released after the first scheduled capture 2026-10-26 23:05:17Z, max(product time, FIRST captured_at), first captured_at kept across refetches (quantum-reviewer 97c80da).'
        assert all(f in d['schema'] for f in F)
        d['stamping']['unsafe_fields'] = {'fields': F, 'before': '9999-12-31', 'note': "FINAL event state after follow-up products (pyIEM _vtec_util.py: status/expire/updated UPDATEd by CON/EXT/CAN/UPG, is_emergency set true by later products; wind/hail/tornado/damage tags and polygon_begin come from sbw rows written per product; area2d source not verified) "
            "(IEM archive rebuilt after the fact): never knowable at available_at; nulled on every row. Forward vintaged capture if a book needs them (quantum-navigator 12-10)."}
        d['pit_from'] = '2010-01-01'; d['modes'] = ['live', 'replay']
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
