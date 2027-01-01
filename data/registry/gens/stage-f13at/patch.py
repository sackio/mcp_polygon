#!/usr/bin/env python3
"""stage-f13at: sec_13f_institutional_v1, ticker from the SEC fails files at their signed publish times (look-ahead fix; quantum-reviewer 8157929f).
Changes: stamping.computed_backfill_until = the new capture's own time, provenance text. BASE = registry it goes on, OUT = where to write,
UNTIL = capture time (only to make entry.json; without it entry.json is used as it is). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'sec_13f_institutional_v1'
live = json.load(open(os.environ['BASE'])); al = live.get('aliases') or {}; ds = live['datasets']; old = {x['name']: Q.entry_sha256(x) for x in ds}
i, = [i for i, x in enumerate(ds) if x['name'] == N]
if os.environ.get('UNTIL'):
    e = json.loads(json.dumps(ds[i])); e['stamping']['computed_backfill_until'] = os.environ['UNTIL']
    p = e['provenance']['producer']; a = 'CUSIP -> ticker via cusip_ticker_ftd_v1.'; assert p.count(a) == 1
    e['provenance']['producer'] = p.replace(a, "CUSIP -> ticker = symbol of the CUSIP's latest SEC fail in the 730 days up to the deadline, from fails files published by "
        "available_at (times of sec_ftd_semimonthly); a latest fail over 180 days old counts only without an XXX marker, with at least 10 managers and at "
        "least half the peak of this and the 4 quarters before; two CUSIPs on one ticker: the one more managers hold.")
    json.dump(e, open(f'{G}/entry.json', 'w'), indent=1, ensure_ascii=False)
ds[i] = json.load(open(f'{G}/entry.json')); O = os.environ.get('OUT', G)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
ch = [(x['name'], Q.entry_sha256(x)) for x in ds if old[x['name']] != Q.entry_sha256(x)]; assert [c[0] for c in ch] == [N]
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(f'{a}\t{b}\tchanged\n' for a, b in ch))
print(len(ds), 'entries, gen', live['generation'][:12], '->', out['generation'], ch)
