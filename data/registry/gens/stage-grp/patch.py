#!/usr/bin/env python3
"""stage-grp: ticker_sector_pit_v1 gains grp_sector / grp_industry, and universe:grp:own_sector / own_industry name them
(quantum-navigator ASK 12-15 05:26Z: qe reads universe membership from exactly the alias col; an engine fallback to
etf_stated_sector is forbidden, so the store carries it). plan:P20
  grp_sector   = sic_division, else 'etf:' + etf_stated_sector   (null-sector row: null = in no group)
  grp_industry = sic_major_group, else 'etf:' + etf_stated_sector
  Same-row derivation in builders/cs_universe_sector_v1.py (mcp_polygon 4d748fb): no new stamps, no row added or changed;
  base columns identical on all 86,583 stored rows. Membership for a string group col (navigator 05:25Z, agreed): an entity is
  a member at t iff its newest row with available_at <= t has a non-empty col value; cs_agg groups by that value."""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'ticker_sector_pit_v1')
assert 'grp_sector' not in e['schema']
e['schema'] = dict(e['schema'], grp_sector='string', grp_industry='string')
e['provenance'] = dict(e['provenance'], producer=e['provenance']['producer'] + "; grp_sector = sic_division else 'etf:'+etf_stated_sector, "
                       "grp_industry = sic_major_group else 'etf:'+etf_stated_sector (same row, no new stamps; mcp_polygon 4d748fb)")
for k, col, was in (('universe:grp:own_sector', 'grp_sector', 'sic_division'), ('universe:grp:own_industry', 'grp_industry', 'sic_major_group')):
    a = dict(al[k]); assert a['col'] == was and a['dataset'] == 'ticker_sector_pit_v1', (k, a)
    a['col'] = col
    a['note'] = (f"the ticker's own group as of t: {was} for stocks, 'etf:'+etf_stated_sector for the named ETFs. A member at t iff "
                 "its newest row with available_at <= t has a non-empty col; cs_agg groups by the col value")
    al[k] = a
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
