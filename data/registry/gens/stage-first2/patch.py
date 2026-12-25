#!/usr/bin/env python3
"""stage-first2: openfda_first_approvals_pit_v1 gains sponsor_earlier_approvals + sponsor_first_approval (thread-quantum-navigator-5 d908ec64, strategy 9500040; owner quantum-data, plan:P20). One changed entry.
Goes with first_known_pit.py beside it (copy to builders/ in the same step). REGISTRY env = live registry dir."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); live = json.load(open(os.environ.get('BASE') or f"{os.environ['REGISTRY']}/registry_v0.json")); ds = live['datasets']; al = dict(live.get('aliases') or {}); old = {d['name']: Q.entry_sha256(d) for d in ds}
e = next(d for d in ds if d['name'] == 'openfda_first_approvals_pit_v1'); assert 'sponsor_first_approval' not in e['schema']
sc = {}
for k, v in e['schema'].items():
    if k == 'ticker': pass
    sc[k] = v
sc.update(sponsor_earlier_approvals='int32', sponsor_first_approval='bool'); e['schema'] = sc
a = 'Sources: refdata openfda_drug_submissions'; p = e['provenance']['producer']; assert p.count(a) == 1
e['provenance']['producer'] = p.replace(a, "sponsor_earlier_approvals (capture rows) = original approvals (NDA, BLA, ANDA) with an earlier action date that the same capture file held for that sponsor, names compared without company words (GENENTECH = GENENTECH INC); sponsor_first_approval = none. A subsidiary whose name hides its parent counts as its own sponsor, and the file names today's owner of an old application: approvals a company bought count, ones it sold do not. Both null on assumed rows. " + a)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}; Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
ch = [(d['name'], Q.entry_sha256(d)) for d in ds if old.get(d['name']) != Q.entry_sha256(d)]; open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(f'{n}\t{h}\tchanged\n' for n, h in ch)); print(out['generation'], ch)
