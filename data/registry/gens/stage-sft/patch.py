#!/usr/bin/env python3
"""stage-sft: split_factors_pit_v1 stamping.stamp_trusted true (quantum-data ask 52ea95fe) + provenance says what the stamps are. Since quantum-feed
d676a15c9 the store is built by build_entry, which floors an untrusted row at its first capture (2026-12-10): a read as of 2025-06-02 returned 0 rows.
Measured on capture 2026-12-22T0852 (29,869 rows): 28,410 'assumed' = 04:00 ET on the ex-date or later, none before it. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'split_factors_pit_v1')
assert d['provenance']['kind'] == 'fact' and 'stamp_trusted' not in d['stamping']
d['stamping']['stamp_trusted'] = True
d['provenance']['producer'] += (
    '. available_utc is a time by which the split was public, by available_basis: announced_edgar / announced_news = the filing or headline; '
    'measured / censored_baseline / assumed_backfill = when our vendor captures first held it; assumed (95% of rows, all history before 2026-11) = 04:00 ET '
    'on the ex-date, a rule and not an observed announcement: the split is in effect by then, and its real announcement was earlier. '
    'TRAP: rows added or restamped after 2026-12-10 can carry an earlier available_utc than the capture that first held them here.')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
