#!/usr/bin/env python3
"""stage-reg4: stamping.stamp_trusted on crypto_perp_funding_history_v2, tsa_checkpoint_daily, eia_weekly_consensus, russell_recon_changes,
google_trends_pit, political_polls_v1 (all kind fact, stage-reg3 gen 9612ca293010). Their stores are built from snapshot captures, so build_versions
floored every row at its first capture: min visible_at 2026-11-15 for all 6 (quantum-data qd-reg3-1211a 12-11 21:29Z). Same class as stage-reg2.
The stamps trusted are the ones quantum-reviewer passed in stage-reg3 (a8529dc): available_at_safe (funding), available_at (TSA next weekday 12:00 ET;
EIA, null -> releaseAt; Russell min(publishedAt, wayback); Trends run capture; polls, null -> first_seen_at). Retraction applies. Residual as passed
in stage-reg3: TSA and polls backfills are current values served at the inferred stamp. Patched onto the live gen. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for n in ('crypto_perp_funding_history_v2', 'tsa_checkpoint_daily', 'eia_weekly_consensus', 'russell_recon_changes', 'google_trends_pit',
          'political_polls_v1'):
    d = next(x for x in ds if x['name'] == n)
    assert d['provenance']['kind'] == 'fact', (n, d['provenance']['kind'])
    assert not d['stamping'].get('stamp_trusted'), n
    d['stamping'] = {**d['stamping'], 'stamp_trusted': True}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
