#!/usr/bin/env python3
"""stage-rowf: insider_replay_scores stamping.row_fields = its 14 cutoff columns (score/pxscore/rule/h5score/clsscore _lo/_hi,
clsscore_q05/q95/q20/q80). Field-level exception to the capture floor, quantum-navigator 12-19 f4b85c33 + ea8b302f (pw8):
served with their row, gated per row by tools/row_fields_gate.py (exact recompute from rows visible at the row's own instant;
load.py and build_versions refuse by name without a passing receipt for the bytes read). Gate on the 12-19 file: PASS
4,395,408 cells. Needs quantum-feed's schema row_fields (pushed first). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
sys.path.insert(0, os.path.join(R, 'tools')); import row_fields_gate as RF
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = dict(live['aliases'])
e = next(d for d in ds if d['name'] == 'insider_replay_scores')
e['stamping'] = {**e['stamping'], 'row_fields': RF.row_fields('insider_replay_scores')}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
print('gen', out['generation'], 'row_fields', e['stamping']['row_fields'])
