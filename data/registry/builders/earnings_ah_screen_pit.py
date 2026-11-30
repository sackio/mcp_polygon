#!/usr/bin/env python3
"""earnings_ah_screen_pit_v1: the per-name event-night after-hours screens of
tradedesk projects/earnings/src/build_ah_particip.py, recomputed AS OF each point on a weekly grid
(Sat 07:00 ET), so a book replaying date D reads the screen as it could have been built at D.
Intake thread-tradedesk-14 agents88-b (requested 11-27, quantum-navigator LOOKAHEAD-CENSUS);
replaces projects/earnings/data/ah_particip{,_census}.json + ah_dollars{,_census}.json for books.

Row (asof, roster, ticker). roster: 'straddle' (ah_panel.parquet, straddle_ckpt events, frozen at
d_pre 2026-06-01) and 'census' (ah_panel_census.parquet, census roster, from 2024-07-01).
An event counts at asof only when its event-night window has closed: d_pre 20:00 ET <= asof.
Every per-event input (rth_vol, amc_vol, ref = d_pre RTH close, amc_v1, amc_v240) is fixed by
d_pre 20:00 ET, so the as-of screen is the full-panel statistic restricted to those events.
Statistics are those of build_ah_particip.py exactly (MIN_EVENTS 5, recent from 2024-07-01,
REST_FROM_MIN 1); the latest asof reproduces ah_particip_census.json / ah_dollars_census.json
(checked by --check).
available_at = the asof grid point for backfilled rows (modelled: computable from data closed by
then) and the build time for a live run; computed_at is always the real build time.
NOT PIT, declared: roster membership and the census AM/PM time come from today's files, so an
event's existence/d_pre is as known now, not as known at asof.
Append-only: an existing (asof, roster) is never rewritten.
Usage: earnings_ah_screen_pit.py [--out PATH] [--check] [--dry]"""
import argparse, datetime as dt, json, os, sys
from zoneinfo import ZoneInfo
import numpy as np, pandas as pd

ET = ZoneInfo('America/New_York')
D = '/mnt/nas/data/code/tradedesk/projects/earnings/data/'
PANELS = {'straddle': D + 'ah_panel.parquet', 'census': D + 'ah_panel_census.parquet'}
REF = {'straddle': ('ah_particip.json', 'ah_dollars.json'),
       'census': ('ah_particip_census.json', 'ah_dollars_census.json')}
OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/earnings_ah_screen_pit_v1.parquet'
MIN_EVENTS, RECENT_FROM, REST_FROM_MIN = 5, '2024-07-01', 1
COLS = ['particip', 'n_events', 'recent_particip', 'recent_n', 'dollars', 'dollars_n',
        'dollars_recent', 'dollars_recent_n', 'dollars_rest', 'rest_n']


def load_panel(path):
    d = pd.read_parquet(path, columns=['symbol', 'd_pre', 'rth_vol', 'amc_vol', 'ref',
                                       'amc_v%d' % REST_FROM_MIN, 'amc_v240'])
    d['d_pre'] = d.d_pre.astype(str).str[:10]
    d['closed'] = pd.to_datetime(d.d_pre).dt.tz_localize(ET) + pd.Timedelta(hours=20)
    return d


def screen(d):
    """build_ah_particip.py's statistics on panel rows d; one row per ticker in either keep set."""
    p = d[(d.rth_vol > 0) & d.amc_vol.notna()].copy()
    p['pr'] = p.amc_vol / p.rth_vol
    g = p.groupby('symbol')['pr']; med, n = g.median(), g.size(); kp = n[n >= MIN_EVENTS].index
    rp = p[p.d_pre >= RECENT_FROM].groupby('symbol')['pr']; rpm, rpn = rp.median(), rp.size()
    dd = p[p.ref > 0].copy(); dd['ahd'] = dd.amc_vol * dd.ref
    gd = dd.groupby('symbol')['ahd']; mdd, nd = gd.median(), gd.size(); kd = nd[nd >= MIN_EVENTS].index
    rc = dd[dd.d_pre >= RECENT_FROM].groupby('symbol')['ahd']; rdm, rdn = rc.median(), rc.size()
    mk = 'amc_v%d' % REST_FROM_MIN
    r = dd[dd[mk].notna() & dd.amc_v240.notna()].copy()
    r['restd'] = (r.amc_v240 - r[mk]).clip(lower=0) * r.ref
    gr = r.groupby('symbol')['restd']; rsm, rsn = gr.median(), gr.size()
    tk = kp.union(kd)
    o = pd.DataFrame(index=tk)
    inp, ind = tk.isin(kp), tk.isin(kd)
    o['particip'] = np.where(inp, med.reindex(tk).round(4), np.nan)
    o['n_events'] = np.where(inp, n.reindex(tk), np.nan)
    o['recent_particip'] = np.where(inp, rpm.reindex(tk).round(4), np.nan)
    o['recent_n'] = np.where(inp, rpn.reindex(tk).fillna(0), np.nan)
    o['dollars'] = np.where(ind, mdd.reindex(tk).round(), np.nan)
    o['dollars_n'] = np.where(ind, nd.reindex(tk), np.nan)
    o['dollars_recent'] = np.where(ind, rdm.reindex(tk).round(), np.nan)
    o['dollars_recent_n'] = np.where(ind, rdn.reindex(tk).fillna(0), np.nan)
    o['dollars_rest'] = np.where(ind, rsm.reindex(tk).round(), np.nan)
    o['rest_n'] = np.where(ind, rsn.reindex(tk).fillna(0), np.nan)
    for c in ('n_events', 'recent_n', 'dollars_n', 'dollars_recent_n', 'rest_n'):
        o[c] = o[c].astype('Int64')
    for c in ('dollars', 'dollars_recent', 'dollars_rest'):
        o[c] = o[c].astype('Int64')
    o.index.name = 'ticker'
    return o.reset_index(), (p.d_pre.max() if len(p) else None)


def grid(first, now):
    """Sat 07:00 ET points from the first Saturday after `first` up to `now`."""
    t = pd.Timestamp(first).tz_localize(ET).normalize() + pd.Timedelta(hours=7)
    t += pd.Timedelta(days=(5 - t.weekday()) % 7 or 7)
    out = []
    while t <= now:
        out.append(t); t += pd.Timedelta(days=7)
    return out


def check(panels):
    bad = 0
    for ro, d in panels.items():
        o, _ = screen(d); o = o.set_index('ticker')
        jp, jd = (json.load(open(D + f)) for f in REF[ro])
        tests = [('particip', jp['particip'], 'particip'), ('n_events', jp['n_events'], 'n_events'),
                 ('recent_particip', jp['recent_particip'], 'recent_particip'), ('recent_n', jp['recent_n'], 'recent_n'),
                 ('dollars', jd['dollars'], 'dollars'), ('dollars_n', jd['n_events'], 'dollars_n'),
                 ('dollars_recent', jd['recent_dollars'], 'dollars_recent'),
                 ('dollars_recent_n', jd['recent_n'], 'dollars_recent_n')]
        if 'rest_dollars' in jd:
            tests += [('dollars_rest', jd['rest_dollars'], 'dollars_rest'), ('rest_n', jd['rest_n'], 'rest_n')]
        for name, ref, col in tests:
            s = o[col].dropna()
            mism = [t for t, v in ref.items() if t not in s.index or abs(float(s[t]) - float(v)) > 1e-9 * max(1, abs(float(v)))]
            extra = len(set(s.index) - set(ref))
            ok = not mism and not extra
            bad += not ok
            print('PASS' if ok else 'FAIL', ro, name, 'ref', len(ref), 'mismatch', len(mism), mism[:3], 'extra', extra)
    return bad


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--out', default=OUT); ap.add_argument('--check', action='store_true')
    ap.add_argument('--dry', action='store_true', help='build everything, write nothing')
    a = ap.parse_args()
    now = pd.Timestamp.now(tz=ET); built = pd.Timestamp.now(tz='UTC')
    panels = {ro: load_panel(p) for ro, p in PANELS.items()}
    if a.check:
        sys.exit(1 if check(panels) else 0)
    have = set()
    old = None
    if os.path.exists(a.out):
        old = pd.read_parquet(a.out)
        have = set(zip(old['asof'].astype(str), old.roster))
    parts = []
    for ro, d in panels.items():
        for t in grid(d.d_pre.min(), now):
            key = (str(t.tz_convert('UTC')), ro)
            if key in have:
                continue
            o, last = screen(d[d.closed <= t])
            if not len(o):
                continue
            live = (now - t) < pd.Timedelta(days=1)
            o.insert(0, 'roster', ro); o.insert(0, 'asof', t.tz_convert('UTC'))
            o['input_last_d_pre'] = last
            o['available_at'] = built if live else t.tz_convert('UTC')
            o['computed_at'] = built
            o['backfilled'] = not live
            parts.append(o)
    new = pd.concat(parts, ignore_index=True) if parts else None
    n_new = 0 if new is None else len(new)
    print('panels', {ro: (len(d), d.d_pre.min(), d.d_pre.max()) for ro, d in panels.items()})
    if new is not None:
        g = new.groupby('roster').agg(asofs=('asof', 'nunique'), rows=('ticker', 'size'),
                                     first=('asof', 'min'), last=('asof', 'max'))
        print(g.to_string())
        assert not new.duplicated(['asof', 'roster', 'ticker']).any()
        assert (pd.to_datetime(new.input_last_d_pre).dt.tz_localize(ET) + pd.Timedelta(hours=20) <= new['asof']).all()
    print('new rows', n_new, 'existing', 0 if old is None else len(old))
    if a.dry or new is None:
        return
    out = new if old is None else pd.concat([old, new], ignore_index=True)
    tmp = a.out + '.tmp'
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    out.to_parquet(tmp, index=False); os.replace(tmp, a.out)
    print('wrote', a.out, len(out))


if __name__ == '__main__':
    main()
