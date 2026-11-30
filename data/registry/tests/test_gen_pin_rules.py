#!/usr/bin/env python3
"""REGISTRY_GEN pins as-of rules (thread-alpaca-1 11-30: a catalog edit mid-run changed v visibility for 9 running legs).
Run on a COPY of the registry dir (arg 1): pinned to aad6a315, pre-11-14 v on stock_day_aggs_unadj is null (that gen's rule)
before and after the copy's catalog.json is rewritten mid-process; unpinned it follows the catalog; a short gen id is refused.
Usage: test_gen_pin_rules.py REGISTRY_COPY_DIR (needs gens/aad6a315...json in it)   exit 0 = pass"""
import json, os, subprocess, sys
D = sys.argv[1]; G = 'aad6a315b9ce0ef76ebc6f5cc72efbe0b9d4ce999a6079a7688a596bd4224d3f'
CODE = r'''
import json,os,sys,time;sys.path.insert(0,".")
import load as L
q=lambda: int(L.load("stock_day_aggs_unadj",cols=["ticker","date","v"],filters=[("ticker","in",["A","AAPL"]),("date",">=","2026-11-02"),("date","<","2026-11-14")],asof="2026-11-12 19:00").v.isna().sum())
a=q()
c=json.load(open("catalog.json"));cd=c.get("datasets",c);L_=cd.values() if isinstance(cd,dict) else cd
x=[e for e in L_ if e.get("name")=="stock_day_aggs_unadj_pit_v1"][0];x["unsafe_fields"]={"fields":["v","transactions"],"before":"2026-11-14","col":"date","release":{"calendar":"XNYS","bdays":1,"at":"18:00:00"}}
time.sleep(1.1);json.dump(c,open("catalog.json","w"))
print(a,q())
'''
def run(env):
    subprocess.run(['cp', os.path.join(D, 'catalog.json'), os.path.join(D, 'catalog.json.orig')], check=True)
    try:
        r = subprocess.run([sys.executable, '-c', CODE], cwd=D, env={**os.environ, **env}, capture_output=True, text=True)
    finally:
        os.replace(os.path.join(D, 'catalog.json.orig'), os.path.join(D, 'catalog.json'))
    return r.stdout.split()[-2:] if r.returncode == 0 else ['ERR', r.stderr.strip().splitlines()[-1][:120]]
checks = []
p = run({'REGISTRY_GEN': G}); checks.append(('pinned: null before and after mid-run catalog edit', len(p) == 2 and p[0] == p[1] and p[0] not in ('0', 'ERR'), p))
u = run({}); checks.append(('unpinned: follows the catalog edit', len(u) == 2 and u[1] == '0', u))
b = run({'REGISTRY_GEN': G[:8]}); checks.append(('short gen refused', b[0] == 'ERR' and 'NoRule' in b[1], b))
bad = 0
for n, ok, got in checks:
    bad += not ok; print('PASS' if ok else 'FAIL', n, got)
sys.exit(1 if bad else 0)
