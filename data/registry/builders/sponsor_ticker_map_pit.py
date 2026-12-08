#!/usr/bin/env python3
"""sponsor_ticker_map_pit_v1 (12-08, Ben #quantum-navigator 17:30Z blocker 2; tradedesk c57ccdb1/f10e887b: FDA_MAP in the biotech books is a
frozen 10-15 copy of sponsor_ticker_map): the sponsor/applicant -> issuer map AS IT WOULD HAVE BEEN BUILT at each month end, so a replay at t
only sees issuers that were listed at t.
Issuers per month end: ticker_snapshots_monthend (Massive /v3/reference/tickers?date=<snap>, 2003-09..; known_at = snap + 1 d 00:00 ET MODELLED for
snaps through 2026-10-31, fetched later; the real fetch time after). Same normalisation, exact/prefix rules and curated aliases as sponsor_ticker_map.py (read from that file, not copied);
curated ALIASES are NOT used (they are today's corporate structure; with CELG missing from the 2004-2016 listings the
fallback mapped CELGENE -> BMY 15 years before the 2019 merger). Names: today's distinct sponsor names (a name -> issuer mapping, not an event; the FDA/CT events themselves are
gated by their own stores).
Rows are VERSIONS keyed (source, source_name, ticker), latest_per that key: one row when a match starts (mapped=True) and one when it stops
(mapped=False), known_at = that snap's available_at. Readers: load('sponsor_ticker_map_pit_v1', asof=t) then mapped & confidence in (high, medium).
Usage: sponsor_ticker_map_pit.py   (last line 'pit')."""
import json, os, re, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'sponsor_ticker_map.py')).read()
ns = {'re': re, 'pd': pd}; exec(src[src.index('STOP='):src.index('iss=pd.read_parquet')], ns)   # STOP, INST, ABBR, norm
exec(src[src.index("AL='''"):src.index("al.pop(")] .replace('al={}', 'al={}'), ns); ns['al'].pop(ns['norm']('BOEHRINGER INGELHEIM'), None)
norm, INST, AL = ns['norm'], ns['INST'], ns['al']; ak = sorted(AL, key=len, reverse=True)
ct = pd.read_parquet(R + 'clinicaltrials_studies.parquet', columns=['sponsor']).sponsor.dropna().drop_duplicates()
fd = pd.read_parquet(R + 'openfda_drug_submissions.parquet', columns=['sponsor_name']).sponsor_name.dropna().drop_duplicates()
dv = pd.read_parquet(R + 'openfda_device_510k.parquet', columns=['applicant']).applicant.dropna().drop_duplicates()
names = pd.concat([pd.DataFrame({'source': 'ct', 'source_name': ct}), pd.DataFrame({'source': 'fda', 'source_name': fd}),
                   pd.DataFrame({'source': 'device', 'source_name': dv})], ignore_index=True)
names['name_norm'] = names.source_name.map(norm); names = names[names.name_norm.str.len() >= 3]
NAMES = list(names.itertuples(index=False))
S = pd.read_parquet(R + 'ticker_snapshots_monthend.parquet', columns=['snap', 'ticker', 'name', 'type', 'cik', 'active_flag', 'delisted_utc', 'available_at'])
# keep untyped rows: before 2016 about half of each snap has type=null, including issuers since delisted (CELG 'CELGENE CORPORATION'
# is null-typed until 2016; navigator da53bbe2). Drop only types known not to be operating-company equity.
NONEQ = {'ETF', 'ETN', 'ETS', 'ETV', 'FUND', 'INDEX', 'WARRANT', 'UNIT', 'RIGHT', 'PFD', 'SP'}
# listed at the snap = active_flag True in that dated listing. The dated listing also carries since-delisted tickers (active_flag False,
# delisted_utc <= snap): without this a mapping never closed (CELGENE -> CELG served after the 2019-11-20 delisting; navigator d5597688).
# ...except a vendor BULK mark (same-cik tickers come back active; navigator b1b5d476):
# Decided INSIDE each snapshot (navigator c2f8d313: no read at t may depend on a later snapshot): a delisted_utc shared by >= 30 inactive
# rows of that same snapshot is a bulk mark (per-snap: bulk dates 37-288 rows, real delisting dates p99.9 = 24).
if os.environ.get('QF_THROUGH'): S = S[S.snap <= os.environ['QF_THROUGH']]   # truncation test: build from snapshots <= t only
_ina = S.active_flag.eq(False) & S.delisted_utc.notna()
_n = S[_ina].groupby(['snap', 'delisted_utc']).snap.transform('size').reindex(S.index).fillna(0)
# ...and only while FRESH (navigator a6629f52, STSA): a shared date counts as a bulk mark only in the snapshot whose month it falls in.
# A real delisting dated earlier (2005-01-03: 247 rows, 2023-06-09 STSA) is repeated in every later snapshot and was counted listed for ever.
_fresh = S.delisted_utc.fillna('').str[:10] >= S.snap.str[:8] + '01'
# CONFIRMED delisting (pk6 GREEN 12-08: INDV/KPTI/PCRX/MGPI... stopped trading the day before their own delisted_utc in 11-2026, yet the
# MISS grace kept them mapped a month): listed inactive at the snap under its OWN date (not a bulk mark) dated in that snap's month -> close now.
DEL = {sn: set(zip(g.ticker, g.cik)) for sn, g in S[_ina & (_n < 30) & _fresh & ~S.type.isin(NONEQ)].groupby('snap')}
S = S[(S.active_flag.eq(True) | (_ina & (_n >= 30) & _fresh)) & ~S.type.isin(NONEQ) & S.name.notna()]
SFX = {'INC', 'INCORPORATED', 'CORP', 'CORPORATION', 'CO', 'COMPANY', 'LTD', 'LIMITED', 'LLC', 'LP', 'PLC', 'SA', 'AG', 'NV', 'BV', 'GMBH',
       'HOLDINGS', 'HLDGS', 'GROUP', 'USA', 'US', 'THE', 'SDN', 'BHD', 'PTY', 'KK', 'SPA', 'AB', 'AS', 'ASA', 'OY', 'SE', 'SAS', 'SRL'}
# Second signal for medium/low prefix strings (navigator 12-08, massive/p0ls): the string names a subsidiary that a candidate issuer
# listed in a 10-K Exhibit 21 ACCEPTED at or before the snap's as-of time (sec_exhibit21_pit_v1). Keys drop AND ('&' vs FDA's dropped
# ampersand). A source field cut at a known length (registry meta field_limits, e.g. Drugs@FDA sponsor_name at 20) may match as a prefix.
_x21 = pd.read_parquet(R + 'sec_exhibit21_pit_v1.parquet', columns=['cik', 'subsidiary', 'available_at'])
def skey(s): return ' '.join(t for t in norm(s).split() if t != 'AND')
_x21 = _x21.assign(k=_x21.subsidiary.map(skey), cik=_x21.cik.astype(str).str.zfill(10)); _x21 = _x21[_x21.k.str.len() >= 5]
X21 = _x21.groupby(['k', 'cik']).available_at.min().reset_index()   # first time each (subsidiary, filer) was public
XD = {}
for k_, c_, a_ in X21.itertuples(index=False): XD.setdefault(k_, []).append((c_, a_))
XK = sorted(XD)
_meta = json.load(open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'meta.json')))
CUT = {'fda': (_meta.get('openfda_drug_submissions', {}).get('field_limits', {}).get('sponsor_name') or {}).get('truncated_at')}
import bisect
def x21(src, raw, ciks, at):
    k = skey(raw)
    if CUT.get(src) and len(raw) == CUT[src]:   # possibly cut: every subsidiary key starting with it
        i = bisect.bisect_left(XK, k); ks = []
        while i < len(XK) and XK[i].startswith(k): ks.append(XK[i]); i += 1
    else: ks = [k] if k in XD else []
    return {c for kk in ks for c, a in XD[kk] if c in ciks and a <= at}
MISS = 2   # a mapping closes at the 2nd consecutive snap its key is not listed (1-month vendor gaps: 1,882 same-cik); later, never earlier
prev = {}; miss = {}; out = []; closed = {}   # closed: key -> its last mapped value, for the same-cik reopen (navigator pk6 (a))
for snap, iss in S.groupby('snap', sort=True):
    # snaps through 2026-10-31 were fetched later (11-02): MODELLED snap + 1 d 00:00 ET, the rule quantum-reviewer accepted for
    # cik_ticker_monthend_pit_v1 (vendor-dated listing taken as the record of that date); later snaps: their real fetch time
    av = (pd.Timestamp(snap, tz='America/New_York') + pd.Timedelta(days=1)).tz_convert('UTC') if snap <= '2026-10-31' \
        else pd.Timestamp(iss.available_at.max()).tz_convert('UTC')
    act_tc = set(zip(iss.ticker[iss.active_flag.eq(True)], iss.cik[iss.active_flag.eq(True)])); act_t = {t for t, _ in act_tc}
    def reused(t, c): return t in act_t and (t, c) not in act_tc   # (b): ticker active ONLY under another cik this snap
    lst = set(zip(iss.ticker, iss.cik))   # listed issuers BEFORE the name-length filter ('HP Inc.' normalises to 2 chars; HPQ is still listed)
    iss = iss.assign(n=iss.name.map(norm)); iss = iss[iss.n.str.len() >= 3]
    idx = {n: g for n, g in iss.groupby('n')}; act = iss.drop_duplicates('ticker').set_index('ticker')
    cur = {}
    for r in NAMES:
        n = r.name_norm; g = None
        if n in idx: g, mt, cf = idx[n], 'exact_norm', 'high'
        else:
            toks = n.split()
            for k in range(len(toks) - 1, 0, -1):
                p = ' '.join(toks[:k])
                if p in idx and len(p) >= 5:
                    # navigator a6629f52: a one-token prefix (low) never maps (ASPEN* -> ASPU, an education company). A longer prefix
                    # (medium) maps only with a second signal: one candidate issuer AND every dropped token is a corporate/legal suffix.
                    if k > 1 and len(idx[p]) == 1 and set(toks[k:]) <= SFX: g, mt, cf = idx[p], 'sponsor_startswith_issuer', 'medium'
                    else:   # low (one-token prefix) or medium without the suffix signal: map only on an Exhibit 21 subsidiary match
                        h = x21(r.source, r.source_name, set(idx[p].cik), av)
                        if h: g, mt, cf = idx[p][idx[p].cik.isin(h)], 'exhibit21_subsidiary', 'medium'
                    break
        if g is not None:
            for t in g.sort_values('active_flag', kind='stable').itertuples(index=False):   # an ACTIVE listing of a ticker wins over its fresh-delisted
                if reused(t.ticker, t.cik): continue                                          # twin (same-name reorg: MDT/ALKS/MYL new cik); never map a
                cur[(r.source, r.source_name, t.ticker)] = (n, t.cik, t.name, mt, cf, len(g))  # ticker the snap lists ACTIVE only under another cik
            continue
        # NO curated aliases here: they encode today's corporate structure (CELGENE -> BMY is the 2019 merger) and the vendor's dated
        # listings miss some since-delisted issuers (CELG absent 2004-2016), so an alias fallback served the merger 15 years early.
    for key, v in list(closed.items()):   # (a) navigator pk6: a closed mapping whose ticker is listed ACTIVE again under the mapped cik reopens
        if key not in cur and (key[2], v[1]) in act_tc: cur[key] = v; closed.pop(key)   # at that snap (the close was a gap; known only now)
    for key, v in cur.items():
        if prev.get(key) != v: out.append((*key, *v, True, snap, av)); closed.pop(key, None)
    for key in list(prev.keys() - cur.keys()):
        if reused(key[2], prev[key][1]) or (key[2], prev[key][1]) in DEL.get(snap, ()):   # (b) reuse, or a confirmed own delisting: close now, no MISS grace
            out.append((*key, prev[key][0], None, None, None, None, 0, False, snap, av)); closed[key] = prev[key]; miss.pop(key, None); continue
        if (key[2], prev[key][1]) in lst: cur[key] = prev[key]; miss.pop(key, None); continue   # ticker still listed under the mapped cik:
        miss[key] = miss.get(key, 0) + 1                                                            # a rename/name drift, not a delisting (navigator b1b5d476)
        if miss[key] >= MISS: out.append((*key, prev[key][0], None, None, None, None, 0, False, snap, av)); miss.pop(key); closed[key] = prev[key]
        else: cur[key] = prev[key]   # still open: not yet confirmed gone
    for key in cur.keys() & miss.keys():
        if key in prev and cur[key] is prev[key]: continue
        miss.pop(key, None)
    prev = cur
d = pd.DataFrame(out, columns=['source', 'source_name', 'ticker', 'name_norm', 'cik', 'issuer_name', 'match_type', 'confidence', 'n_candidates',
                               'mapped', 'snap', 'available_at'])
d['available_at'] = pd.to_datetime(d.available_at, utc=True).astype('datetime64[us, UTC]')
d = d.sort_values(['source', 'source_name', 'ticker', 'available_at']).reset_index(drop=True)
p = os.environ.get('QF_OUT') or R + 'sponsor_ticker_map_pit_v1.parquet'; d.to_parquet(p + '.part', index=False); os.replace(p + '.part', p)
last = d.groupby(['source', 'source_name', 'ticker']).last(); 
print('pit', len(d), 'rows', 'mapped now', int(last.mapped.sum()), 'closed', int((~d.mapped).sum()), 'first available_at', d.available_at.min(), 'snaps', S.snap.nunique())
