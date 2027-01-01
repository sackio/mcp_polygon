#!/usr/bin/env python3
"""stage-vbtpanel (thread-quantum-navigator-7 b9d2ac73, c0330bc7; entry signed quantum-reviewer@ec1a960): new log table vbt_panel_bars_v1. Needs store code 21078e847 (signed quantum-reviewer@337d34f) and its folder and mount. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'vbt_panel_bars_v1'
E = 'e27772633de00feef48a005a255e5e436c5d2363963a6fd31e104d56b868ca92'; W = '175fe25d59576d85065e880fd2bcae93de5d7eddd5ccf8ef579249bcd2f4a114'
new = json.load(open(f'{G}/entry.json')); assert Q.entry_sha256(new) == E
live = json.load(open(os.environ['BASE'])); al = live.get('aliases') or {}; ds = live['datasets']
assert N not in [x['name'] for x in ds]; ds.append(new)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
assert out['generation'] == W, out['generation']
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{E}\tnew\n')
print(len(ds), 'entries, gen', live['generation'][:12], '->', out['generation'])
