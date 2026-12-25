#!/usr/bin/env python3
"""stage fund-div-1225: dividends_pit_v1 and dividends_hist_v1 hold a fund's amount to its ex-date (quantum-reviewer 84e21b5d; rule f091ea2e8 signed at quantum-reviewer 517c312).
provenance.producer changes, and stamping.asof_cadence daily -> minute: daily served a row stamped 08:00 on the ex-date from the next midnight (massive 92f6c7a9).
META=1 makes the same cadence change in meta.json and catalog.json; run that only AFTER the source files are restamped, or a company's dividend shows from 00:00 on its declaration date. BASE env = registry to apply on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = '/mnt/nas/data/code/forks/mcp_polygon/data/registry'
SAY = (". A fund's record (type ETF, ETS or ETV at the ex-date and an ex-date more than 7 days after the declaration, or type unknown and more than 120 days; "
       "qfdata/asof/fund_dividends.py) is stamped 08:00 ET on its ex-date, MODELLED, not its yearly schedule's declaration date, and is served from 08:01 ET that day. "
       "A date without a time (declaration date, or ex-date where none is declared) is stamped 23:59:59 ET of that date and served from the next midnight")
ADD = {'dividends_pit_v1': SAY + '. A version captured after the first pull keeps the later of that and its capture; a captured row is served from the minute after the start of the pull that caught it; a revision is not served before the held version it replaces',
       'dividends_hist_v1': SAY}
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}; rows = []
for n, add in ADD.items():
    e, = [d for d in ds if d['name'] == n]; was = Q.entry_sha256(e); assert 'fund_dividends.py' not in e['provenance']['producer']
    assert e['stamping']['asof_cadence'] == 'daily'; e['stamping']['asof_cadence'] = 'minute'; e['provenance']['producer'] += add; rows.append((n, Q.entry_sha256(e), 'changed')); print(n, was, '->', rows[-1][1])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows)); print('gen', live['generation'][:12], '->', out['generation'])
if os.environ.get('META'):
    m = json.load(open(f'{R}/meta.json')); c = json.load(open(f'{R}/catalog.json'))
    for n in ADD:
        if n in m: m[n]['asof_cadence'] = 'minute'
        next(x for x in c['datasets'] if x['name'] == n)['asof_cadence'] = 'minute'
    for f, j, esc in (('meta.json', m, False), ('catalog.json', c, True)):
        open(f'{R}/{f}.fd', 'w').write(json.dumps(j, indent=1, ensure_ascii=esc)); os.replace(f'{R}/{f}.fd', f'{R}/{f}'); print('updated', f)
