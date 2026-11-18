#!/usr/bin/env python3
"""lab_reads: map quantum-lab's read inventory (/mnt/nas/data/quantum/lab/inventory-1118/lab-reads.tsv, quantum-navigator 11-18)
to catalog dataset_ids + their as-of rule. Writes intake/_status/quantum-lab.tsv (book_label=lab_thread, dataset_id) so
rule_gaps.py counts lab inputs, and intake/_status/_LAB_READS.tsv (every row: dataset_id, rule status)."""
import csv, json, os, re, sys
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import visible
SRC = sys.argv[1] if len(sys.argv) > 1 else '/mnt/nas/data/quantum/lab/inventory-1118/lab-reads.tsv'
cat = json.load(open(H + '/catalog.json'))['datasets']
TPL = re.compile(r'[<{*]|/ticker=|/year_month=|YYYY|\bDAY\b|=\*|=T\b|=YM\b|/D\.parquet')
CATP = sorted(((TPL.split(x['path'])[0].rstrip('/'), x['name'].rstrip('/')) for x in cat
               if (x.get('path') or '').startswith('/') and len(TPL.split(x['path'])[0].rstrip('/').split('/')) > 4), key=lambda t: -len(t[0]))
CATN = {x['name'].rstrip('/') for x in cat}
ALIAS = (('/mnt/store/zquantum/', '/mnt/server5/zquantum/'), ('/volume2/overflow/', '/mnt/overflow/'))
LABOWN = re.compile(r'/zquantum/(lab|qf-lab)/|/quantum/lab/|gpusearch|qf-engine batch|bars-v1 replay output|re-export')


def match(cell):
    for p in [('/mnt' + m if m.startswith(('/store/', '/volume2/')) else m) for m in re.findall(r'(?:/mnt|/store|/volume2)/[^\s,;)\]>]+', cell or '')]:
        q0 = TPL.split(p)[0].rstrip('/')
        for q in {q0, q0.replace('/mnt/store/zquantum/', '/mnt/server5/zquantum/'), q0.replace('/mnt/store/zquantum/', '/mnt/server4_store/zquantum/'),
                  q0.replace('/mnt/volume2/overflow/', '/mnt/overflow/'), q0.replace('/mnt/server5/zquantum/', '/mnt/server4_store/zquantum/')}:
            for pre, n in CATP:
                if q == pre or q.startswith(pre + '/') or pre.startswith(q + '/'): return n, p
        return 'UNREGISTERED', p
    for w in re.findall(r'[a-z][a-z0-9_]{5,}', cell or ''):
        if w in CATN: return w, w
    return ('API' if re.search(r'REST|api\.|/v[123]/|MCP|NATS|market\.', cell or '', re.I) else 'UNREGISTERED'), (cell or '')[:80]


rows = list(csv.DictReader(open(SRC), delimiter='\t'))
out = []
for r in rows:
    ds, p = match(r.get('path_or_tool'))
    if ds == 'UNREGISTERED' and r.get('input'): ds2, _ = match(r['input']); ds = ds2 if ds2 not in ('UNREGISTERED', 'API') else ds
    if ds == 'UNREGISTERED' and LABOWN.search((r.get('path_or_tool') or '') + ' ' + p): ds = st = 'LAB-OWN'
    elif ds in ('UNREGISTERED', 'API'): st = ds
    else:
        try: visible.rule(ds); st = 'rule'
        except visible.NoRule as x: st = 'NoRule: ' + str(x).split(': ', 1)[-1][:120]
    out.append((r['lab_thread'], r['input'][:100], p, ds, st, r.get('asof_applied', '')[:60]))
with open(H + '/intake/_status/_LAB_READS.tsv', 'w') as f:
    f.write('lab_thread\tinput\tpath\tdataset_id\trule\tlab_asof_applied\n'); f.writelines('\t'.join(x) + '\n' for x in out)
with open(H + '/intake/_status/quantum-lab.tsv', 'w') as f:
    f.write('book_label\tpath\tclass\tcollection\tmeaning\tknown_at_rule\tdataset_id\n')
    f.writelines(f'{x[0]}\t{x[2]}\tLAB\t\tquantum-lab read inventory 11-18\t\t{x[3]}\n' for x in out)
import collections
c = collections.Counter('rule' if x[4] == 'rule' else x[4].split(':')[0] for x in out)
print(len(out), 'lab rows', dict(c), '| distinct datasets without rule:', len({x[3] for x in out if x[4].startswith('NoRule')}),
      '| distinct unregistered paths:', len({x[2] for x in out if x[3] == 'UNREGISTERED'}))
