"""sponsor_ticker_map_pit_v1 gate receipt (12-08). Reads go through load(name, asof=t), the books' path (it serves the newest capture),
never read_parquet (navigator dad4afcf: a parquet-only gate passed on bytes no reader saw). Asserts: the newest capture IS the current parquet;
a read at t returns only versions known by t; CELGENE -> CELG at 2015-06-30 and never -> BMY before the 2019 merger; CELGENE not -> CELG
after the 2019-11-20 delisting (2020-06-30); mappings close (count); a planted 2099 version is never visible; no mapped ticker first
listed after t."""
import os, sys, hashlib, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import visible, load
N = 'sponsor_ticker_map_pit_v1'; R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
cap = pd.read_csv(R + f'_snapshots/{N}/_captures.tsv', sep='\t', header=None).iloc[-1]
sha = hashlib.sha256(open(R + N + '.parquet', 'rb').read()).hexdigest()
assert cap.iloc[2] == sha or os.environ.get('GATE_NO_CAPTURE'), f'newest capture {cap.iloc[1]} {cap.iloc[2][:8]} is not the current parquet {sha[:8]}: capture first'   # GATE_NO_CAPTURE: the RED run on an uncaptured build
print('newest capture', cap.iloc[1], cap.iloc[2][:8], '== parquet')
t = '2015-06-30 12:00'; tu = pd.Timestamp(t, tz='America/New_York').tz_convert('UTC')
v = load.load(N, asof=t); v = v[v.mapped]
assert len(v) and (v.available_at <= tu).all(); print('load at', t, ':', len(v), 'mapped rows, newest known', v.available_at.max())
cel = v[v.name_norm.str.startswith('CELGENE')]; assert not (cel.ticker == 'BMY').any() and (cel.ticker == 'CELG').any(), cel; print('CELGENE at', t, '->', sorted(set(cel.ticker)))
w = load.load(N, asof='2020-06-30 12:00'); w = w[w.mapped]
cel2 = w[w.name_norm.str.startswith('CELGENE')]; assert not (cel2.ticker == 'CELG').any(), cel2; print('CELGENE at 2020-06-30 ->', sorted(set(cel2.ticker)) or 'unmapped')
now = load.load(N, asof=pd.Timestamp.now(tz='America/New_York').strftime('%Y-%m-%d %H:%M'))
print('load now:', len(now), 'keys,', int(now.mapped.sum()), 'mapped,', int((~now.mapped).sum()), 'closed'); assert (~now.mapped).sum() > 0
d = pd.read_parquet(R + N + '.parquet')   # planted negative: the rule itself must hide a 2099 version injected into the bytes
pf = d.iloc[[0]].copy(); pf['source_name'] = '__planted__'; pf['available_at'] = pd.Timestamp('2099-01-01', tz='UTC')
assert (visible.visible(N, pd.concat([d, pf], ignore_index=True), '2026-12-08 12:00').source_name != '__planted__').all(); print('planted 2099 version: not visible')
s_all = pd.read_parquet(R + 'ticker_snapshots_monthend.parquet', columns=['snap', 'ticker', 'active_flag']); s = s_all[s_all.active_flag.eq(True)]
first = s.groupby('ticker').snap.min(); late = v[v.ticker.map(first) > '2015-06-30']
assert late.empty, late.head(); print('no mapped ticker first listed after', t[:10])
# gap closes (navigator b1b5d476): a mapping closes only after 2 consecutive snaps without its ticker listed (active, or a vendor bulk mark)
# under the mapped cik -- a 1-snap vendor gap never closes. Counted: closes later reopened under the same cik (longer gaps).
L = pd.read_parquet(R + 'ticker_snapshots_monthend.parquet', columns=['snap', 'ticker', 'cik', 'type', 'active_flag', 'delisted_utc'])
_i0 = L.active_flag.eq(False) & L.delisted_utc.notna(); _n0 = L[_i0].groupby(['snap', 'delisted_utc']).snap.transform('size').reindex(L.index).fillna(0)
DEL = set(zip(*[L[c][_i0 & (_n0 < 30) & (L.delisted_utc.fillna('').str[:10] >= L.snap.str[:8] + '01') & ~L.type.isin({'ETF', 'ETN', 'ETS', 'ETV', 'FUND', 'INDEX', 'WARRANT', 'UNIT', 'RIGHT', 'PFD', 'SP'})] for c in ('snap', 'ticker', 'cik')]))   # builder d0496cd: a CONFIRMED own delisting (inactive, delisted_utc in the snap's month, not a bulk mark) closes at once, before the NONEQ filter as the builder counts it
L = L[~L.type.isin({'ETF', 'ETN', 'ETS', 'ETV', 'FUND', 'INDEX', 'WARRANT', 'UNIT', 'RIGHT', 'PFD', 'SP'})]   # the builder's equity filter (a listing as a fund is not the issuer listed)
ina = L.active_flag.eq(False) & L.delisted_utc.notna(); n_ = L[ina].groupby(['snap', 'delisted_utc']).snap.transform('size').reindex(L.index).fillna(0)
L = L[L.active_flag.eq(True) | (ina & (n_ >= 30) & (L.delisted_utc.fillna('').str[:10] >= L.snap.str[:8] + '01'))]   # bulk mark only in its own month (builder 3b88e9f)   # the builder's per-snapshot bulk rule
listed = set(zip(L.snap, L.ticker, L.cik))
sn = sorted(s_all.snap.unique()); prv = dict(zip(sn[1:], sn[:-1]))
v_ = d.sort_values(['source', 'source_name', 'ticker', 'available_at']); g_ = v_.groupby(['source', 'source_name', 'ticker'])
v_ = v_.assign(pcik=g_.cik.shift(1), nm=g_.mapped.shift(-1), ncik=g_.cik.shift(-1))
cl = v_[~v_.mapped]
A = L[L.active_flag.eq(True)]; act_tc = set(zip(A.snap, A.ticker, A.cik)); act_t = set(zip(A.snap, A.ticker))
def reused(c, t, k): return (c, t) in act_t and (c, t, k) not in act_tc   # pk6 (b): ticker ACTIVE only under another cik at that snap
early = cl[[((c, t, k) in listed or (prv.get(c), t, k) in listed) and not reused(c, t, k) and (c, t, k) not in DEL for c, t, k in zip(cl.snap, cl.ticker, cl.pcik)]]
same_name = early[early.name_norm.notna()]
print('closes:', len(cl), '| closed while the ticker was still listed under the mapped cik at that or the previous snap:', len(early),
      '| confirmed own delisting (closed at once):', int(sum((c, t, k) in DEL for c, t, k in zip(cl.snap, cl.ticker, cl.pcik))), '| later reopened same cik:', int((cl.nm.eq(True) & cl.ncik.eq(cl.pcik)).sum())); assert early.empty, early[['source_name', 'ticker', 'pcik', 'snap']].to_string()
print('PASS')
# classes, not names (navigator a6629f52, 11259b08): no low-confidence (one-token prefix) mapping; no open mapping to a ticker inactive in the
# latest snapshot unless that ticker is listed there under the mapped cik (STSA class). Report tradedesk p1mi's 10 as-of-now additions.
cf = now[now.mapped].confidence.value_counts().to_dict(); print('mapped now by confidence:', cf); assert cf.get('low', 0) == 0, cf
sl = L.snap.max(); act = set(L[(L.snap == sl) & L.active_flag.eq(True)].ticker); lc = set(zip(L[L.snap == sl].ticker, L[L.snap == sl].cik))
bad = now[now.mapped & ~now.ticker.isin(act) & ~pd.Series([(t, c) in lc for t, c in zip(now.ticker, now.cik)], index=now.index)]
print('open mappings to a ticker inactive at', sl, 'and not listed under the mapped cik:', len(bad))
if len(bad): print(bad[['source', 'source_name', 'ticker', 'cik', 'confidence', 'available_at']].to_string())
assert bad.empty
for t in 'ASPU CHRS GSK INCY INDV KNSA KPTI PCRX SNY STSA'.split():
    x = now[now.mapped & now.ticker.eq(t)]
    print(f'  {t}: {"mapped from " + str(len(x)) + " sponsor names, confidence " + ",".join(sorted(set(x.confidence))) + " e.g. " + "; ".join(x.source_name.head(3)) if len(x) else "not mapped now"}')
# navigator pk6 classes (12-08): (a) a closing whose ticker is listed ACTIVE again later under the mapped cik must have reopened by
# that snap; (b) no open mapping is served at a snap where its ticker is ACTIVE only under another cik (reuse closes at once).
ga = cl.merge(A[['snap', 'ticker', 'cik']].rename(columns={'snap': 'rs', 'cik': 'pcik'}), on=['ticker', 'pcik']); ga = ga[ga.rs > ga.snap]
ga = ga.groupby(['source', 'source_name', 'ticker', 'snap']).rs.min().reset_index()
op = v_[v_.mapped].assign(end=g_.snap.shift(-1).reindex(v_[v_.mapped].index).fillna('9999'))
ro = ga.merge(op[['source', 'source_name', 'ticker', 'snap']].rename(columns={'snap': 'os'}), on=['source', 'source_name', 'ticker'])
ro = ro[(ro.os > ro.snap) & (ro.os <= ro.rs)].drop_duplicates(['source', 'source_name', 'ticker', 'snap'])
na = len(ga) - len(ro); print('(a) closings whose ticker is active again later under the mapped cik:', len(ga), '| reopened by then:', len(ro), '| not:', na)
x = op.merge(A[['snap', 'ticker', 'cik']].rename(columns={'snap': 'ls', 'cik': 'lcik'}), on='ticker'); x = x[(x.ls >= x.snap) & (x.ls < x.end)]
xb = x[[reused(a, b, c) for a, b, c in zip(x.ls, x.ticker, x.cik)]].drop_duplicates(['source', 'source_name', 'ticker', 'snap'])
print('(b) open mappings served at a snap where the ticker is active only under another cik:', len(xb))
if len(xb): print(xb[['source_name', 'ticker', 'cik', 'lcik', 'snap', 'ls']].head(10).to_string())
assert na == 0 and xb.empty
print('PASS (classes)')
# Exhibit 21 second signal (navigator 12-08, massive/p0ls). Every exhibit21_subsidiary row must be backed by a subsidiary its mapped cik
# listed in an EX-21 accepted at or before the row's available_at (recomputed here from sec_exhibit21_pit_v1, not the builder's lookup).
# Named outcomes: KNSA, BLCO, SPRY recovered; ASPU, STSA, NHC, USAR never served through it. Counts vs the pre-fix capture's lost strings.
import re as _re, json as _json, bisect as _bi
X = pd.read_parquet(R + 'sec_exhibit21_pit_v1.parquet', columns=['cik', 'subsidiary', 'available_at']); X['cik'] = X.cik.astype(str).str.zfill(10)
_src = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'builders', 'sponsor_ticker_map.py')).read()
_ns = {'re': _re, 'pd': pd}; exec(_src[_src.index('STOP='):_src.index('iss=pd.read_parquet')], _ns); _norm = _ns['norm']
def _k(s): return ' '.join(t for t in _norm(s).split() if t != 'AND')
X['k'] = X.subsidiary.map(_k); first = X.groupby(['k', 'cik']).available_at.min()
_cut = (_json.load(open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'meta.json')))['openfda_drug_submissions'].get('field_limits', {}).get('sponsor_name') or {}).get('truncated_at')
e21 = d[d.match_type.eq('exhibit21_subsidiary') & d.mapped]
FK = {}
for (kk, c), a in first.items(): FK.setdefault(c, []).append((kk, a))
def backed(r):
    k = _k(r.source_name); pre = r.source == 'fda' and _cut and len(r.source_name) == _cut
    return any(a <= r.available_at and (kk.startswith(k) if pre else kk == k) for kk, a in FK.get(r.cik, []))
unb = e21[[not backed(r) for r in e21.itertuples(index=False)]]
print('exhibit21 mapped rows:', len(e21), '| strings', e21.source_name.nunique(), '| tickers', e21.ticker.nunique(), '| not backed by an EX-21 public by then:', len(unb))
assert unb.empty, unb[['source', 'source_name', 'ticker', 'cik', 'available_at']].head(20).to_string()
nm = now[now.mapped]
for t in ['KNSA', 'BLCO', 'SPRY']:
    x = nm[nm.ticker.eq(t)]; print(f'  {t} now: ' + '; '.join(f'{a} [{b}]' for a, b in zip(x.source_name, x.match_type)))
bad_names = nm[nm.ticker.isin(['ASPU', 'STSA', 'NHC', 'USAR']) & nm.match_type.ne('exact_norm')]
print('ASPU/STSA/NHC/USAR mapped now through a prefix or EX-21 rule:', len(bad_names)); assert bad_names.empty, bad_names[['source_name', 'ticker', 'match_type']].to_string()
tr = {'KNSA': 'KINIKSA PHARMACEUTICALS (UK), LTD.', 'BLCO': 'BAUSCH LOMB IRELAND', 'SPRY': 'ARS PHARMS OPERATION'}
miss = [t for t, s in tr.items() if not ((nm.ticker == t) & nm.source_name.str.upper().eq(s.upper())).any()]
print('tradedesk strings recovered:', [t for t in tr if t not in miss], '| missing:', miss); assert not miss
L0 = '/mnt/nas/data/code/forks/mcp_polygon/data/registry/receipts_r0/sponsor_losses_1502_to_d0496cd.tsv'
if os.path.exists(L0):
    lo = pd.read_csv(L0, sep='\t'); rk = set(zip(nm.source, nm.source_name))
    lo['recovered'] = [(a, b) in rk for a, b in zip(lo.source, lo.source_name)]
    print('pre-fix lost strings, recovered / rejected by confidence:', {c: (int(g.recovered.sum()), int((~g.recovered).sum())) for c, g in lo.groupby('confidence')})
print('PASS (exhibit21)')
