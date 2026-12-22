#!/usr/bin/env python3
"""conditions_ref_v1: Massive /v3/reference/conditions (trade + quote condition codes, every asset class) as vintaged DATA
(quantum-library ASSIGN 12-10 b52809f8, agreed quantum-navigator b1fe8041, quantum-data/p1gc; memo 8adf009b; plan:P20). Input to qf-library's
eligibility / big_move / last_sale condition rules and its tape:halt / tape:ssr detectors, replacing their embedded tables.
One row per vendor condition per version. key (asset_class, type, id, name): the vendor reuses an id across types (1 = sale_condition and
quote_condition) and once within a type (stocks quote_condition 30 = 'In View Of Common' and legacy 'Equipment Changeover').
  update_rules -> cons_updates_high_low, cons_updates_open_close, cons_updates_volume, mc_updates_high_low, mc_updates_open_close,
                  mc_updates_volume (null when the vendor gives none); sip_mapping -> sip_cta, sip_utp, sip_finra_tdds, sip_opra.
  role (curated here, not the vendor's): stocks quote_condition 43 luld_pause, 21 halt_news, 27 halt_pending, 29 halt_related, 16 resume;
       stocks short_sale_restriction_indicator 57 ssr_on, 58 ssr_continue, 59 ssr_off, 60 ssr_in_effect; null otherwise.
  ext_hours_volume_excluded (curated here): true for stocks sale_condition 8 Closing Prints and 22 Prior Reference Price, false for every
       other code. Extended-hours volume leaves these out though the vendor has cons_updates_volume = true for both; the day-volume
       exclusion is the vendor's own cons_updates_volume = false (15, 16, 38). Replaces qf-library's pinned EXTENDED_VOLUME_EXCLUDED
       (quantum-data ASSIGN fc0977cd; Ben #quantum-navigator 12-21 19:19, no hard coding). Basis is EMPIRICAL, no exchange spec: it matches
       the vendor's /v2/aggs extended-hours minutes (qf-library c44023d16, EXTENDED_VOLUME_VERSION 2026-12-21.2, bars/eligibility.rs;
       NVDA 2026-12-18 material mismatches 26 -> 0 per 900 minutes; quantum-data 09ede9a3).
  known_at = the pull time (UTC). The vendor publishes no history of this table, so the first version is visible only from its pull.
APPEND-ONLY: a pull adds a version for a key only when its content changed (or the key is new); a key the vendor dropped gets a version
with dropped=True. Stored rows are never rewritten.  Usage: conditions_ref_v1.py   (POLYGON_API_KEY from env or mcp_polygon/.env)"""
import os, re, sys, json, hashlib, urllib.request, pandas as pd
RD = os.environ.get('COND_OUT_DIR') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
OUT = os.path.join(RD, 'conditions_ref_v1.parquet')
key = os.environ.get('POLYGON_API_KEY') or re.search(r'^POLYGON_API_KEY=(.*)$', open('/mnt/nas/data/code/forks/mcp_polygon/.env').read(), re.M).group(1).strip().strip('"\'')
ROLE = {('stocks', 'quote_condition', 43): 'luld_pause', ('stocks', 'quote_condition', 21): 'halt_news', ('stocks', 'quote_condition', 27): 'halt_pending',
        ('stocks', 'quote_condition', 29): 'halt_related', ('stocks', 'quote_condition', 16): 'resume',
        ('stocks', 'short_sale_restriction_indicator', 57): 'ssr_on', ('stocks', 'short_sale_restriction_indicator', 58): 'ssr_continue',
        ('stocks', 'short_sale_restriction_indicator', 59): 'ssr_off', ('stocks', 'short_sale_restriction_indicator', 60): 'ssr_in_effect'}
EXT_VOL_EXCL = {('stocks', 'sale_condition', 8), ('stocks', 'sale_condition', 22)}
K = ['asset_class', 'type', 'id', 'name']
V = ['data_types', 'exchange', 'legacy', 'description', 'sip_cta', 'sip_utp', 'sip_finra_tdds', 'sip_opra',
     'cons_updates_high_low', 'cons_updates_open_close', 'cons_updates_volume', 'mc_updates_high_low', 'mc_updates_open_close', 'mc_updates_volume', 'role', 'ext_hours_volume_excluded', 'dropped']
COLS = K + V + ['content_sha', 'known_at']
now = pd.Timestamp.now(tz='UTC').floor('s')
rows, url = [], f'https://api.polygon.io/v3/reference/conditions?limit=1000&apiKey={key}'
while url:
    with urllib.request.urlopen(urllib.request.Request(url, headers={'User-Agent': 'qf-data'}), timeout=60) as r: j = json.load(r)
    if j.get('status') not in ('OK', None): sys.exit(f'REFUSED: vendor status {j.get("status")}')
    rows += j.get('results') or []
    nxt = j.get('next_url'); url = (nxt + ('&' if '?' in nxt else '?') + f'apiKey={key}') if nxt else None
if len(rows) < 50: sys.exit(f'REFUSED: only {len(rows)} conditions pulled')
def flat(c):
    u = c.get('update_rules') or {}; cu, mu = u.get('consolidated') or {}, u.get('market_center') or {}; s = c.get('sip_mapping') or {}
    d = dict(asset_class=c.get('asset_class'), type=c.get('type'), id=int(c['id']), name=c.get('name'),
             data_types=','.join(c.get('data_types') or []), exchange=c.get('exchange'), legacy=bool(c.get('legacy', False)), description=c.get('description'),
             sip_cta=s.get('CTA'), sip_utp=s.get('UTP'), sip_finra_tdds=s.get('FINRA_TDDS'), sip_opra=s.get('OPRA'),
             cons_updates_high_low=cu.get('updates_high_low'), cons_updates_open_close=cu.get('updates_open_close'), cons_updates_volume=cu.get('updates_volume'),
             mc_updates_high_low=mu.get('updates_high_low'), mc_updates_open_close=mu.get('updates_open_close'), mc_updates_volume=mu.get('updates_volume'),
             role=ROLE.get((c.get('asset_class'), c.get('type'), int(c['id']))),
             ext_hours_volume_excluded=(c.get('asset_class'), c.get('type'), int(c['id'])) in EXT_VOL_EXCL, dropped=False)
    d['content_sha'] = hashlib.sha256(json.dumps([d[v] for v in V], default=str).encode()).hexdigest()[:16]
    return d
cur = pd.DataFrame([flat(c) for c in rows]).drop_duplicates(K)
miss = [r for r in list(ROLE) + sorted(EXT_VOL_EXCL) if not ((cur.asset_class == r[0]) & (cur.type == r[1]) & (cur.id == r[2])).any()]
if miss: sys.exit(f'REFUSED: curated role / ext_hours_volume_excluded codes missing from the vendor table: {miss}')
old = pd.read_parquet(OUT) if os.path.exists(OUT) else pd.DataFrame(columns=COLS)
for c in COLS:   # a column added after the first pull (ext_hours_volume_excluded 12-21): null on the versions pulled before it
    if c not in old.columns: old[c] = None
last = old.sort_values('known_at').groupby(K, dropna=False).tail(1) if len(old) else old
m = cur.merge(last[K + ['content_sha']], on=K, how='left', suffixes=('', '_old'))
add = m[m.content_sha != m.content_sha_old].drop(columns=['content_sha_old'])
gone = last[~last.set_index(K).index.isin(cur.set_index(K).index) & (last.dropped != True)].copy()
if len(gone): gone['dropped'] = True; gone['content_sha'] = 'dropped'
add = pd.concat([add, gone[add.columns.drop('known_at', errors='ignore')]], ignore_index=True)
if add.empty:   # pulled and compared OK: mark it checked, so the watchdog ages it by this run, not by the last change (12-15 STALE 5 d)
    open(OUT + '.checked', 'w').write(now.isoformat() if hasattr(now, 'isoformat') else str(now)); print('no change; versions', len(old)); sys.exit(0)
add['known_at'] = now
new = pd.concat([old[COLS], add[COLS]], ignore_index=True) if len(old) else add[COLS]
new['ext_hours_volume_excluded'] = new.ext_hours_volume_excluded.astype('boolean')
new['known_at'] = pd.to_datetime(new.known_at, utc=True).astype('datetime64[us, UTC]'); new['id'] = new.id.astype('int64')
new = new.sort_values(K + ['known_at']).reset_index(drop=True)
assert not new.duplicated(K + ['known_at']).any()
new.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('conditions_ref versions', len(new), 'added', len(add), 'keys', cur.shape[0], 'roles', int(cur.role.notna().sum()),
      cur.groupby(['asset_class', 'type']).size().to_dict())
