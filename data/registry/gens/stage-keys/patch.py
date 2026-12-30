#!/usr/bin/env python3
"""stage-keys: eight entries of quantum-data's with corrected keys, taken from its signed files (quantum-data c0e892b6, 12-29); only key and
planted_future may differ from the live entry. Then `retired` (serving field, not signed) on splits and congress_trades: refused in replay and live
as-of reads, the files stay (quantum-data 1da16afd, quantum-navigator af25c252); RETIRE=<names> picks which; stage-keysb runs this with splits only. BASE = registry it goes on. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); S = '/mnt/store/zquantum/qf-data/staging/'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
W = {'sec_10k_property_states_v1': 'eb6d1baad40105dc', 'dod_contract_announcements_v2': '85023e0b0719100b', 'related_companies': '6b3416ceff014a36',
     'etf_dividends_proxyset': '92866f02c7f08dd9', 'splits_vintages_v1': '676e7a90d7d8ddce', 'ipos_vintages_v1': '9aa04a789f5ed39c',
     'eps_ttm_pit_v2': '0dd2042ae8b1fad4', 'benzinga_news_ticker_ts': '0f0fe659652dd029'}
rows = []
for name, new in W.items():
    e = json.load(open(S + ('prop-states-1229/entry.json' if name == 'sec_10k_property_states_v1' else f'keys-1229/{name}.entry.json')))
    i = next(i for i, d in enumerate(ds) if d['name'] == name); o = ds[i]; h = Q.entry_sha256(e)
    ch = sorted(k for k in {*o, *e} if o.get(k) != e.get(k))
    assert e['name'] == name and h.startswith(new), (name, h); assert set(ch) <= {'key', 'planted_future'} and ch, (name, ch)
    print(name, h[:16], o['key'], '->', e['key'], 'storage', o['storage']['format'])
    ds[i] = e; rows.append(f'{name}\t{h}\tchanged\n')
RET = {'splits': 'split_factors_pit_v1', 'congress_trades': 'congress_trades_v2'}
WHY = {'splits': 'one row per split as captured from 2026-11-15; no history before',
       'congress_trades': 'store starts 2026-11-15; v2 holds the filings from their own filing times'}
for name, new in ((n, r) for n, r in RET.items() if n in os.environ.get('RETIRE', 'splits,congress_trades').split(',')):
    i = next(i for i, d in enumerate(ds) if d['name'] == name); h = Q.entry_sha256(ds[i]); assert any(d['name'] == new and not d.get('retired') for d in ds)
    ds[i] = {**ds[i], 'retired': {'since': '2026-12-30', 'replacement': new, 'reason': f'{WHY[name]}; use {new}'}}
    assert Q.entry_sha256(ds[i]) == h, name; print(name, 'retired, entry hash unchanged', h[:16])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(rows))
print('gen', live['generation'][:12], '->', out['generation'], len(ds))
