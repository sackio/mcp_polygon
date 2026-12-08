#!/usr/bin/env python3
"""Signed gen (12-08, Ben #quantum-navigator 17:55Z, massive/p0jk, plan:P20): factor_returns_v1 NEW = store.factor_returns, 18 getfactormodels
models, one pull per model (builders/factor_returns.py), each row stamped at its (modelled) publication time, class revisable (a9b: the sources
revise history; one pull held, marked revisable in replay). Replaces ff5_mom_daily_v2 for readers of FF5+momentum (ff6 daily here).
pit_from = the first available_at (env PIT_FROM)."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = [d for d in live['datasets'] if d['name'] != 'factor_returns_v1']; al = dict(live.get('aliases') or {}); PF = os.environ['PIT_FROM']
ds.append({'name': 'factor_returns_v1', 'publisher': 'massive', 'owner': 'massive',
    'schema': {'model': 'string', 'frequency': 'string', 'factor': 'string', 'date': 'date32', 'value': 'float64',
               'available_at': 'timestamp_us_utc', 'pulled_at': 'timestamp_us_utc', 'basis': 'string', 'superseded_at': 'timestamp_us_utc'},
    'key': ['model', 'frequency', 'factor', 'date', 'available_at'], 'event_time_col': 'date',
    'stamping': {'asof_cadence': 'minute', 'avail_col': 'available_at', 'avail_unit': 'us', 'latest_per': ['model', 'frequency', 'factor', 'date']},
    'frontier': {'kind': 'schedule', 'schedule': 'weekly pull (builders/factor_returns.py); sources update monthly (French, AQR) or yearly'},
    'revisions': {'class': 'revisable', 'from': PF}, 'pit_from': PF,
    'provenance': {'kind': 'fact', 'producer': 'massive builders/factor_returns.py (mcp_polygon@eb8efbd) via getfactormodels (sackio fork b9675ab): Ken French library, AQR, global-q.org, Stambaugh, He-Kelly-Manela, Daniel-Hirshleifer-Sun; first-pull rows stamped by a MODELLED release rule (monthly libraries: 1st of period-month+3 ET (M+2 early in 2 of 58 Wayback captures; quantum-reviewer 2b651ae6); annual sets: Jul 1 of next year), later pulls at pull time'},
    'planted_future': {'key': {'model': '__planted__', 'frequency': 'd', 'factor': '__planted__', 'date': '2099-01-01', 'available_at': '2099-01-01T00:00:00Z'}},
    'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live', 'replay'],
    'mode': 'reference', 'storage': {'format': 'file', 'location': '/mnt/nas/data/code/forks/mcp_polygon/data/refdata', 'glob': 'factor_returns_v1.parquet'},
    'market_wide': True})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
