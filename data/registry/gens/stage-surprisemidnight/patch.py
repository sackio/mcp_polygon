"""benzinga_surprise_firstseen_v1: exclude becomes a list of two rules (thread-quantum-data-22 8d46cba4; signed quantum-reviewer 31863e511)."""
import json, os, sys
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.environ['QF_PIPELINE'])
from qfdata.asof import registry as Q
r = json.load(open(os.environ.get('BASE') or os.path.join(H, '../../registry_v0.json')))
e = [d for d in r['datasets'] if d['name'] == 'benzinga_surprise_firstseen_v1'][0]
assert isinstance(e['exclude'], dict), 'already a list'
e['exclude'] = [e['exclude'], {'path': '/mnt/nas/data/quantum/refdata/benzinga_surprise_firstseen_midnight.parquet', 'key': ['benzinga_id', 'metric'], 'on': 'print_at', 'from': 'print_from', 'to': 'print_to'}]
h = Q.entry_sha256(e); assert h.startswith('64fb48b948ca'), h
r['generation'] = Q.generation(r['datasets'], r.get('aliases')); Q.validate(r)
json.dump(r, open(os.path.join(H, 'registry_v0.json'), 'w'), indent=1, ensure_ascii=False)
open(os.path.join(H, 'entries_to_sign.tsv'), 'w').write('name\tentry_sha256\tnew_or_changed\nbenzinga_surprise_firstseen_v1\t%s\tchanged\n' % h)
print(h, r['generation'])
