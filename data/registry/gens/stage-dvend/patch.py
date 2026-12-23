#!/usr/bin/env python3
"""stage-dvend: dividends_hist_v1 frontier.input_end 2026-10-31 (quantum-data ask 44d5ca8d, quantum-navigator d1ac7907): the entry said "closed" only in
text, so a read as of November or later was served with those months' dividends missing. input_end marks 10-31 as the last complete day.
NEEDS patches/store_refuse_after_input_end.patch in quantum-feed first: today's store service refuses only a window that STARTS past input_end; a plain
point read as of 2026-12-01 still answered 357 rows. ORDER: patch live, publish this gen, rebuild the store at once (until the rebuild, store_door
refuses EVERY read of it, because the stored frontier, 12-06, is past input_end).
Why 10-31 and not 10-25: rows by ex-date match dividends_all through 10-31 (10-26: 190 vs 190; 10-30: 4,924 vs 4,925; 10-31: 690 vs 693), then 0 from
11-01 (11-02: 0 vs 862). A read during 10-26 shows 89 of the 190 because 101 have no declaration_date and are visible from 00:00 ET the day AFTER the
ex-date (daily cadence over a 00:00 ex-date stamp); dividends_pit_v1 answers the same 89. Late, not missing. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'dividends_hist_v1')
assert d['frontier']['kind'] == 'schedule' and 'input_end' not in d['frontier']
d['frontier']['input_end'] = '2026-10-31'
d['frontier']['schedule'] = ('closed: ex-dates through 2026-10-31 only; a read as of a later time is refused: read dividends_pit_v1. TRAPS: dividends declared by '
                            'the as-of time with an ex-date after 2026-10-31 are not here at any as-of time; a dividend with no declaration_date '
                            '(available_basis modelled_ex, 47% of rows since 2015) is visible from 00:00 ET the day after its ex-date')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
