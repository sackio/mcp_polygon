#!/usr/bin/env python3
"""stage-rnfull: ticker_renames_pit_v1 provenance for the full rebuild. Replaces stage-rn4 (its four reviewed rows are in here). BASE=live registry. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__))
live = json.load(open(os.environ['BASE'])); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); e = {d['name']: d for d in ds}['ticker_renames_pit_v1']
assert 'stage-rn4' not in e['provenance']['producer'] and 'stage-rnfull' not in e['provenance']['producer'], 'base already carries a rename restatement'
e['provenance']['producer'] += (' RESTATED (full rebuild, gens/stage-rnfull): cik pairs no longer depend on the input row order. A link needs the same CIK and the same kind '
  'and series of security; known unequal FIGIs or different vendor types link only if daily bars up to the effective month-end show the handover in consecutive sessions '
  '(close ratio 0.67-1.5); a tie makes no link; cik rows that only change the spelling of one ticker without bars on both sides are dropped. 12 more reviewed rows with exact '
  'dates (HEB->AIM, PIP->ALT, GALE->SLS, UMRX->COGT, CHX->PPC, RKY->TAP, NTLI->VMED, DVSA->VRNM, FRH->GLG, RIO->VALE, NYLD->CWEN, NYLD.A->CWEN.A). Two tickers of one FIGI dated '
  'the same day are ordered by the daily bar of that day (the ticker that traded is the new one; no bar or two bars: no link): NB->NIOB 2023-03-21 is now NIOB->NB, and '
  'the reversed CTM->ONOV 2022-10-13 appended on 2026-12-24 is gone. Every other figi row and every earlier reviewed row is unchanged. The daily run only appends. Replays before and after this gen differ on the cik rows.')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
