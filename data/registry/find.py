#!/usr/bin/env python3
"""Search the dataset registry: python3 data/registry/find.py <term> [term...]  (all terms must match name/description/columns/source/traps/consumers)."""
import json,sys,os
c=json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)),'catalog.json')))['datasets']
q=[t.lower() for t in sys.argv[1:]]
for d in c:
    h=' '.join([d['name'],str(d.get('description','')),str(d.get('source','')),str(d.get('traps','')),str(d.get('consumers','')),' '.join(x[0] for x in d.get('columns',[]))]).lower()
    if all(t in h for t in q) or not q:
        print(f"{'STALE ' if d.get('stale') else ''}{'FROZEN@'+str(d.get('max') or d.get('mtime','')[:10])+' ' if d.get('frozen') else ''}{d['name']}  {d.get('min','')}..{d.get('max','')}  rows={d.get('rows')}  {d['path']}\n    {d.get('description','')}  [upstream: {d.get('upstream','-')}] [consumers: {d.get('consumers','-')}]")
