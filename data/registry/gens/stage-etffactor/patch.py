#!/usr/bin/env python3
"""stage-etffactor: ticker_sector_pit_v1, inputs_visible_at = available_at on modelled_snap+1d rows (quantum-data eb69d42b). The file's own stamp (2026-11-02 09:02 ET) hid every
stated-factor and stated-size row of the backfilled month-ends until then. The producer text changes and captures_from is added. BASE env = registry to apply on. plan:P20
At publish: cs_universe_sector_v1.py -> builders/ and a new frozen builders_cs_sector_<sha8>/ (with levinv_class.py) that CronJob qd-cs-sector is pointed at; then the file; then a full store build."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); n = 'ticker_sector_pit_v1'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
d = next(x for x in ds if x['name'] == n); p = d['provenance']['producer']; a = "inputs_visible_at = the file's own stamp;"; assert p.count(a) == 1
d['provenance']['producer'] = p.replace(a, "inputs_visible_at = available_at on modelled_snap+1d rows, else the file's own stamp (CORRECTED 2026-12-25: the modelled rows carried the file's stamp 2026-11-02 and were hidden until then; no value changed);")
d['revisions']['captures_from'] = os.environ.get('CAPTURES_FROM', '2026-12-25T17:00:00Z')   # the older captures hold the hidden stamp; the corrected file is captured after this, with the publish
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{n}\t{Q.entry_sha256(d)}\tchanged\n'); print('base', live['generation'][:12], 'gen', out['generation'][:12], n, Q.entry_sha256(d))
