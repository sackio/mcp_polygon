#!/usr/bin/env python3
"""stage-desk13f: sec_13f_institutional_v1, sec_ftd_semimonthly and congress_trades_v2 entries from thread-quantum-data-12 (b057d4fd, 2bb133d3; desk strategies 9500071, 9500091; plan:P20).
entries.json = its two full entries. BASE env = registry to apply on (default live).
On the go: CAPTURES_FROM and BACKFILL_UNTIL env = the real 13F capture's time and one minute later; both change the 13F entry hash.
Signed by quantum-reviewer 56a195bc (89a3f5e64e02, a70fced57fc9, 6d04ba57294b) on these terms for 13F: only those two values replaced, captures_from = the labelled capture's
capture_at, computed_backfill_until at most 60 s later with no other capture at or before it, 0 rows with avail_basis = live in that capture (checked here), final hash and both
values sent to quantum-reviewer before publishing, and quantum-feed 1b3bb45bd in every copy that validates the registry."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: d for d in live['datasets']}
new = {**json.load(open(f'{G}/entries.json')), **json.load(open(f'{G}/entry_congress.json'))}; e = new['sec_13f_institutional_v1']
if os.environ.get('CAPTURES_FROM'):
    import pandas as pd
    cf, bu = os.environ['CAPTURES_FROM'], os.environ['BACKFILL_UNTIL']; SN = f'{os.path.dirname(R)}/refdata/_snapshots/sec_13f_institutional_v1'
    c = pd.read_csv(f'{SN}/_captures.tsv', sep='\t'); t = pd.to_datetime(c.capture_at, utc=True, format='ISO8601'); a, b = pd.Timestamp(cf), pd.Timestamp(bu)
    assert pd.Timedelta(0) < b - a <= pd.Timedelta(seconds=60), 'computed_backfill_until must be within 60 s after captures_from'
    k = c[(t >= a) & (t <= b)]; assert len(k) == 1 and t[k.index[0]] == a, 'not exactly one capture, at captures_from'
    x = pd.read_parquet(f'{SN}/{k.file.iloc[0]}', columns=['avail_basis']); n_live = int((x.avail_basis != 'history').sum()); assert n_live == 0, f'{n_live} rows not history: do not publish, send them to quantum-reviewer'
    e['revisions']['captures_from'] = cf; e['stamping']['computed_backfill_until'] = bu
for n in new:
    assert n in old and new[n]['name'] == n, n
    for k in sorted(set(old[n]) | set(new[n])):
        if old[n].get(k) != new[n].get(k): print(n, k, '\n   old', json.dumps(old[n].get(k)), '\n   new', json.dumps(new[n].get(k)))
ds = [new.get(d['name'], d) for d in live['datasets']]; al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        if Q.entry_sha256(old[x['name']]) != Q.entry_sha256(x): fh.write(f"{x['name']}\t{Q.entry_sha256(x)}\tchanged\n")
print('base', live['generation'][:12], 'gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
