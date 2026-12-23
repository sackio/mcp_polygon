#!/usr/bin/env python3
"""stage-erta: earnings_release_arrivals_v1 CHANGED (provenance text only; schema, key, stamping unchanged). The 8-K arrives at its EDGAR
release (acceptance + 5 min; 06:10 ET on the filing date if held overnight), not at SEC acceptance. quantum-navigator a3d5a408. plan:P20
New builder: earnings_release_arrivals.py in this directory; it replaces builders/earnings_release_arrivals.py when the gen is published,
because the 08:10 ET cron runs that path from the working tree."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
p = next(d for d in ds if d['name'] == 'earnings_release_arrivals_v1')['provenance']
def rep(a, b):
    assert p['producer'].count(a) == 1, a; p['producer'] = p['producer'].replace(a, b)
rep('earliest_at/earliest_src = the first arrival,', 'earliest_at/earliest_src = the first arrival (the 8-K counted at its EDGAR release, not its acceptance),')
rep("available_at = that arrival's own time (wire_first_seen_at = our receipt is its own version).",
    "available_at = that arrival's own time (wire_first_seen_at = our receipt is its own version); for the 8-K it is the EDGAR release, "
    "acceptance + 5 min, or 06:10 ET on SEC's filingDate when EDGAR held it overnight (_apis_util.edgar_release, checked on 9,905 filings since "
    "2026-11-02 against mind first_seen_at; before that inferred). Rows built before this gen used acceptance.")
rep("every stamp is the publisher's own public time for that row (EDGAR acceptance, Benzinga/wire published_at)",
    "every stamp is the public time for that row (EDGAR release by rule from SEC's acceptance and filingDate, Benzinga/wire published_at)")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
