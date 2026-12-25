#!/usr/bin/env python3
"""stage-first3 (quantum-navigator 70a71ee1, strategy 9500040, Ben #quantum-navigator 12-25 11:14, plan:P20): openfda_first_approvals_pit_v1 fills sponsor, ticker and earlier approvals on 121 NDA/BLA rows
from the FDA's approval letters. One changed entry (provenance only), catalog.json unchanged. In the same step: first_known_pit.py beside it -> builders/. REGISTRY = live registry dir, QF_PIPELINE = qf-data pipeline dir."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'openfda_first_approvals_pit_v1'
live = json.load(open(os.environ['REGISTRY'] + '/registry_v0.json')); ds = live['datasets']; al = dict(live.get('aliases') or {}); old = {d['name']: Q.entry_sha256(d) for d in ds}
e = next(d for d in ds if d['name'] == N); p = e['provenance']['producer']; assert 'assumed_letter' not in p
def r(a, b):
    global p
    assert p.count(a) == 1, a; p = p.replace(a, b)
r('Both null on assumed rows. Sources: refdata openfda_drug_submissions and its captures, sponsor_ticker_map_pit_v1.',
  "Both null on assumed rows. known_basis assumed_letter (121 NDA and BLA rows visible 2025-12-23..2026-11-15): available_at by the assumed rule, but sponsor_name = the addressee of the FDA's approval letter, dated the action date, "
  "not today's owner; sponsor_earlier_approvals counted in the newest web.archive.org copy of the FDA's file from before the row, plus letter rows since (a generic approved in between is missed; the same limits on parents, bought and sold approvals: "
  "OMEROS shows none because it sold OMIDRIA); ticker and ticker_confidence = sponsor_ticker_map_pit_v1 as of the row, whose times before 2026-11 are modelled from month-end listings. Generics (ANDA) stay null, as do 10 NDA/BLA rows without a readable letter. "
  "Sources: refdata openfda_drug_submissions and its captures, sponsor_ticker_map_pit_v1, openfda_letter_sponsors (frozen).")
e['provenance']['producer'] = p
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}; Q.validate(out)
ch = [d['name'] for d in ds if old[d['name']] != Q.entry_sha256(d)]; assert ch == [N], ch
json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False); open(f'{G}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{Q.entry_sha256(e)}\tchanged\n')
print('gen', out['generation'], len(ds)); print(open(f'{G}/entries_to_sign.tsv').read())
