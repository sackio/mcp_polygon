#!/usr/bin/env python3
"""The by-name half of stage-treastotals: the same field_avail split and note in external.json, meta.json and catalog.json (visible.py reads catalog.json).
Run in the same step as the publish, on quantum-data's DM only. Default = dry run; `go` writes. Hold /tmp/wdcat.lock. plan:P20"""
import json, os, re, sys
R = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); N = 'treasury_auctions_pit_v1'; GO = sys.argv[1:] == ['go']
src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'patch.py')).read()
NOTE = ' ' + eval(re.search(r'NOTE = (\(.*?"\))\nOLD', src, re.S)[1]).strip(); OLD = re.search(r'OLD = "(.*?)"\n', src)[1]
NEW = {"^(high_yield|high_discount_rate|high_investment_rate|bid_to_cover|indirect_accepted|direct_accepted|has_result|source)$": 'result_ts',
       "^(total_tendered|total_accepted|primary_dealer_accepted)$": 'totals_known_ts'}
todo = []
for f, asc in (('external.json', False), ('meta.json', False), ('catalog.json', True)):
    p = f'{R}/{f}'; raw = open(p).read(); d = json.loads(raw)
    rows = [d[N]] if f == 'meta.json' else [x for x in (d['datasets'] if f == 'catalog.json' else d) if x['name'] == N]
    assert len(rows) == 1, f
    assert json.dumps(d, indent=1, ensure_ascii=asc).strip() == raw.strip(), f'{f} does not round-trip'
    e = rows[0]; assert e['field_avail'] == {OLD: 'result_ts'}, (f, e['field_avail'])
    e['field_avail'] = dict(NEW); e['traps'] = (e.get('traps') or '').rstrip() + NOTE; todo.append((p, json.dumps(d, indent=1, ensure_ascii=asc)))
for p, s in todo:
    if GO:
        open(p + '.tt', 'w').write(s); os.replace(p + '.tt', p)
    print('wrote' if GO else 'would write', p)
