#!/usr/bin/env python3
"""rule_gaps: datasets that books read (intake/_status dataset_id) for which visible.rule() refuses, ranked by book count.
Every replay reading one of these is demoted to candidate by alpaca-1's historical-gate (quantum-navigator 11-18).
Writes intake/_status/_RULE_GAPS.tsv (n_books, dataset, owner, reason) and prints the headline count.
Run after each build_catalog (watchdog --catalog does)."""
import csv, glob, json, os, sys, collections
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import visible
books = collections.defaultdict(set)
for f in glob.glob(H + '/intake/_status/*.tsv'):
    if os.path.basename(f).startswith('_'): continue
    for r in csv.DictReader(open(f), delimiter='\t'):
        d = (r.get('dataset_id') or '').rstrip('/')
        if d and d not in ('-', 'API', 'UNREGISTERED'):
            books[d].update(x.strip() for x in r['book_label'].split(',') if x.strip())
cat = {e['name'].rstrip('/'): e for e in json.load(open(H + '/catalog.json'))['datasets']}
gaps = []
for d, b in books.items():
    if d not in cat: continue   # asof_inputs snapshots: served by resolve_dataset_asof, not row rules
    try: visible.rule(d)
    except visible.NoRule as x: gaps.append((len(b), d, cat[d].get('owner', ''), str(x).split(': ', 1)[-1][:160]))
gaps.sort(reverse=True)
with open(H + '/intake/_status/_RULE_GAPS.tsv', 'w') as f:
    f.write('n_books\tdataset\towner\treason\n'); f.writelines('\t'.join(map(str, g)) + '\n' for g in gaps)
print(f'book-read catalog datasets: {sum(1 for d in books if d in cat)} | without a rule: {len(gaps)} | books affected: {len(set().union(*[books[g[1]] for g in gaps])) if gaps else 0}')
for g in gaps[:int(sys.argv[1]) if len(sys.argv) > 1 else 15]: print(' ', *g, sep='\t')
