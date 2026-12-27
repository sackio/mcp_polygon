#!/usr/bin/env python3
"""stage-epschg: new entry benzinga_eps_estimate_changes_v1 (thread-quantum-data-19 2b3d1a27; quantum-data/p2ci). Not before the master sha of
the builder. Draft changed: revisions.from 2026-12-28 (from then a row counts from the first logged store build that holds it; before, from
available_at), provenance names the registration rule. The file must be registered in external.json, NOT meta.json: a meta.json refdata file is
snapshotted, and a snapshots build of a computed entry floors every row at its first capture. BASE env = registry to apply on. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); SHA = os.environ.get('EPS_SHA', '4f1c255f7')
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
e = json.load(open('/mnt/store/zquantum/qf-data/staging/fund-cols-1227/registry/benzinga_eps_estimate_changes_v1.json')); assert e['name'] not in {d['name'] for d in ds}
e['revisions']['from'] = '2026-12-28'
e['frontier']['schedule'] = '07:30 and 18:30 America/New_York daily (CronJob quantum-feed/qd-eps-est-changes), after the benzinga_earnings_vintages_v1 captures'
e['provenance']['inputs'] = ['benzinga_earnings_vintages_v1', 'split_factors_pit_v1']
e['provenance']['producer'] = e['provenance']['producer'].replace('4f1c255f7', SHA) + '. split_ratio other than 1.0: a split fell between the two captures, so change can mix two share bases. after_report true: not a forecast'
ds.append(e); out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write(f"name\tentry_sha256\tnew_or_changed\n{e['name']}\t{Q.entry_sha256(e)}\tnew\n")
print(e['name'], Q.entry_sha256(e)); print('gen', live['generation'][:12], '->', out['generation'])
