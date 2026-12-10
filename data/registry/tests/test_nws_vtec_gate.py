#!/usr/bin/env python3
"""nws_vtec_events gate (quantum-navigator 12-10 7916aae7, plan:P20), on the staged rule (--registry, default gens/stage-nwv):
  1. every sampled row is hidden one step (1 s) before its visible_at and shown at it, and visible_at >= available_at (the product
     release; never utc_issue, the event begin);
  1b. a row released after the first scheduled capture (2026-10-26 23:05:17Z) is never visible before its first captured_at (quantum-reviewer 97c80da);
  2. every unsafe_fields column (final state: status, utc_expire, utc_updated, utc_polygon_end, is_emergency, tags, utc_polygon_begin, area2d) is null on EVERY row served at t (final-state look-ahead);
  3. a planted 2099 row is never served.
Usage: python3 tests/test_nws_vtec_gate.py [--registry R] [--out TSV]. Exit 1 on any FAIL."""
import argparse, json, os, sys
H = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, H)
import pandas as pd, numpy as np
import visible
ap = argparse.ArgumentParser(); ap.add_argument('--registry', default=f'{H}/gens/stage-nwv/registry_v0.json'); ap.add_argument('--out'); ap.add_argument('--file', help='parquet to gate (default: the entry storage path)')
a = ap.parse_args()
N = 'nws_vtec_events'; F = None   # = the staged entry's unsafe_fields (status, expire, updated, polygon, is_emergency, tags, area2d)
reg = [d for d in json.load(open(a.registry))['datasets'] if d['name'] == N][0]
E = dict(reg['stamping']); E['name'] = N; F = E['unsafe_fields']['fields']
visible._entry = lambda name, _e=visible._entry: E if name.rstrip('/') == N else _e(name)
visible._CAT.setdefault('d', {})[N] = E
df = pd.read_parquet(a.file or f"{reg['storage']['location']}/{reg['storage']['glob']}")
rows = []; bad = 0
def rec(check, ok, detail):
    global bad; bad += not ok; rows.append((N, check, 'PASS' if ok else 'FAIL', detail)); print('PASS' if ok else 'FAIL', check, detail)
s = df.sample(2000, random_state=7).reset_index(drop=True); s['_i'] = range(len(s))
v = visible.visible_at(N, s)
early = int((v < s.available_at).sum())
rec('stamp', early == 0, f'visible_at before available_at: {early} of {len(s)}; rows whose event begins after visible_at: {int((s.utc_issue > v).sum())} (served, not look-ahead)')
CAP0 = pd.Timestamp('2026-10-26 23:05:17', tz='UTC')
prod = pd.to_datetime(df.product_id.str[:12], format='%Y%m%d%H%M', utc=True, errors='coerce').fillna(df.utc_prodissue)
post = df[prod >= CAP0]; vp = visible.visible_at(N, post); early_cap = int((vp < post.captured_at).sum())
rec('captured', len(post) > 0 and early_cap == 0, f'products released after the first capture {CAP0}: {len(post)} rows; replay-visible before their first captured_at: {early_cap}')
miss = 0; late = 0
for t, g in s.assign(_v=v).groupby('_v'):
    before = set(visible.visible(N, g.drop(columns='_v'), t - pd.Timedelta(seconds=1))._i); at = set(visible.visible(N, g.drop(columns='_v'), t)._i)
    late += len(before); miss += len(set(g._i) - at)
rec('step', late == 0 and miss == 0, f'served 1 s before visible_at: {late}; not served at visible_at: {miss}')
for t in [pd.Timestamp('2012-06-01 20:00', tz='UTC'), pd.Timestamp('2020-03-02 20:00', tz='UTC'), pd.Timestamp('2026-12-01 20:00', tz='UTC')]:
    w = df[(df.available_at > t - pd.Timedelta(days=30)) & (df.available_at <= t)]
    o = visible.visible(N, w, t); nn = {f: int(o[f].notna().sum()) for f in F}
    rec('unsafe_null', len(o) > 0 and sum(nn.values()) == 0, f't={t} served {len(o)} rows; non-null final-state values {nn}')
p = df.head(1).copy()
for c in ['available_at', 'utc_issue', 'utc_prodissue']: p[c] = pd.Timestamp('2099-01-01', tz='UTC')
o = visible.visible(N, pd.concat([df.tail(1000), p]), pd.Timestamp('2026-12-10', tz='UTC'))
rec('planted', not (o.utc_issue >= pd.Timestamp('2099-01-01', tz='UTC')).any(), f'planted 2099 row served: {bool((o.utc_issue >= pd.Timestamp("2099-01-01", tz="UTC")).any())}')
if a.out: pd.DataFrame(rows, columns=['name', 'check', 'verdict', 'detail']).to_csv(a.out, sep='\t', index=False)
sys.exit(1 if bad else 0)
