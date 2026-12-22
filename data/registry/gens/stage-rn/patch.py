#!/usr/bin/env python3
"""stage-rn (on stage-al 53cbbd9076d9): ticker_renames_pit_v1 cik route on ACTIVE month-end rows (quantum-data 67a37679, massive/p14k).
File gens/stage-rn/out/ticker_renames_pit_v1.parquet sha 819d15e0f52ff34a: 3,549 rows (figi 1,306 unchanged; cik 79 -> 2,243), built 12-22
by Job massive-renames-rn. Restaged after quantum-reviewer 57c6903: a handover-month row needs equal FIGIs (258 -> 23 kept). 23 old cik pairs drop out (12 handovers without a FIGI match, e.g. CCE>CCEP, WLTW>WTW; 11 linked only through inactive rows: BAMI>BNJ, CENT.A>CENTA, CLNYPA>DBRG, FVEVV>ALR,
KWIC>KW, LILKV>LILAK, NCTPD>DS, NHFPA>NXDT, NRCIA>NRC, OSAT>NXPL, SPFR>CAA). HEB>AIM stays out: the vendor FIGIs differ
(BBG007F5WZY6 vs BBG000JL6Z80), so the quantum-reviewer b9542f1 FIGI rule drops it. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('53cbbd9076d9'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'ticker_renames_pit_v1')
p = e['provenance']['producer']; a = "and cik_ticker_map (same CIK, consecutive month-end tickers within 62 days; source cik)"
assert a in p
e['provenance']['producer'] = p.replace('(mcp_polygon@beb7589)', '').replace('  ', ' ').replace(a,
    "and cik_ticker_monthend_pit_v1 ACTIVE rows only (same CIK, one ticker's last active month-end then another's first active one "
    "within 62 days, strictly later, or the same month-end when the old ticker is never active again AND both FIGIs are known and equal; source cik). Inactive rows never "
    "count: a delisted ticker keeps inactive rows to today (12-22 quantum-data 67a37679; cik rows 79 -> 2,243). A cik row is kept "
    "only if both FIGIs are known and equal, or a FIGI is missing and the old ticker is listed active nowhere within 62 days after. RESTATED 2026-12-22 "
    "(in-place correction, gen of stage-rn): +2,187 cik rows, -23 cik rows; replays before and after this gen differ on exactly those rows")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
