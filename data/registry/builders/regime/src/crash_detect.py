"""crash-detect-r1 (Ben #tradedesk-regime 2026-10-17 15:53: "look at all major crash events ... build a model that detects it
with a high degree of accuracy"). Earlier runs found NO ex-ante lead (NOTES daily-r1..pooled-combined-r1: <=1.5x chance
outside 2020), so this scores DETECTION AS IT UNFOLDS: how much of each drawdown a detector avoids, and how often it
exits for nothing.

Episodes: every zigzag leg falling >= 10% (and the >= 20% subset), per asset: a peak is confirmed by a >= 10% rise off
the prior trough, a trough by a >= 10% rebound (2010 and 2011 count; they vanished under an ATH-based definition).
  A: SPX closes 1975-2026 (one series, 51 years).
  B: 21 liquid ETFs 2003-2026 (US index, sector, intl, HY credit), adjusted daily OHLC; pooled.
Detector -> alarm[t] known at the close of t. Fixed rule for every detector: out of the market from the close of an
alarm day until K=10 sessions pass with no alarm, then back in at the close. The intraday-low stop (B only) exits AT the
trigger price inside the day instead. 5bp per switch.
Per detector: share of episodes it was out before HALF the depth was reached ("caught early"), median share of the
episode loss avoided, false exits/yr (exits starting outside any >=10% episode; exits inside a 5-10% dip reported
apart), time out, CAGR / Sharpe / maxDD vs buy-and-hold, by half and ex-2020.
ML: gradient boosting on causal price + VIX + credit features, walk-forward by year (expanding train), label = "inside
an episode before half its depth" (the state worth exiting in).

  docker run --rm --memory 6g --memory-swap 6g -v /mnt/nas/data/code:/code -w /code/tradedesk/projects/regime \
    192.168.1.207:5050/vbt-env:2026-09-10-rust python src/crash_detect.py
"""
import sys

import os
import numpy as np
import realcost as RC
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier

REF = "/code/forks/mcp_polygon/data/refdata"
K = 10
COST = float(os.environ.get("COST_BP", "5")) / 1e4   # COST_BP=0 -> gross
D_EP = 0.10
ETFS = ["SPY", "QQQ", "IWM", "DIA", "MDY", "EFA", "EEM", "EWJ", "EWG", "EWU", "EWZ", "FXI", "HYG",
        "XLF", "XLK", "XLE", "XLY", "XLI", "XLB", "XLU", "XLP", "XLV"]


def cboe(name, col):
    s = pd.read_parquet(f"{REF}/{name}.parquet", columns=["date", col])
    return s.assign(date=pd.to_datetime(s.date)).set_index("date")[col].astype(float).sort_index()


def episodes(c, d=D_EP):
    """zigzag legs: every peak-to-trough decline >= d, where a peak is confirmed once the price has risen >= d off the
    prior trough (so 2010 and 2011 count, instead of vanishing inside the 2007-2013 under-water stretch).
    Returns peak, cross (first close <= -d from the peak), half, trough, depth, days."""
    v, idx = c.values, c.index
    n = len(v)
    out = []
    pk, tr, mode = 0, 0, "up"          # up: tracking a peak; down: tracking a trough after a >= d fall
    for i in range(1, n):
        if mode == "up":
            if v[i] > v[pk]:
                pk = i
            elif v[i] / v[pk] - 1 <= -d:
                mode, tr, cross = "down", i, i
        else:
            if v[i] < v[tr]:
                tr = i
            elif v[i] / v[tr] - 1 >= d:          # rebound >= d confirms the trough
                out.append((pk, cross, tr))
                mode, pk = "up", i
    if mode == "down":
        out.append((pk, cross, tr))
    rows = []
    for pk, cross, tr in out:
        depth = v[tr] / v[pk] - 1
        seg = v[pk:tr + 1] / v[pk] - 1
        half = pk + int(np.argmax(seg <= depth / 2))
        rows.append(dict(peak=idx[pk], cross=idx[cross], half=idx[half], trough=idx[tr], depth=depth, days=tr - pk))
    return pd.DataFrame(rows, columns=["peak", "cross", "half", "trough", "depth", "days"])


def feats(c, vix=None, credit=None):
    r = np.log(c).diff()
    f = pd.DataFrame(index=c.index)
    for h in (1, 5, 20, 63):
        f[f"r{h}"] = c / c.shift(h) - 1
    for h in (63, 252):
        f[f"dd{h}"] = c / c.rolling(h, min_periods=20).max() - 1
    for h in (5, 20, 63):
        f[f"rv{h}"] = r.rolling(h).std() * np.sqrt(252)
    f["rv5_63"] = f.rv5 / f.rv63
    f["rv20_252"] = f.rv20 / (r.rolling(252).std() * np.sqrt(252))
    f["sma50"] = c / c.rolling(50).mean() - 1
    f["sma200"] = c / c.rolling(200).mean() - 1
    f["skew20"] = r.rolling(20).skew()
    f["down_days10"] = (r < 0).rolling(10).sum()
    if vix is not None:
        v = vix.reindex(c.index).ffill(limit=3)
        f["vix"] = v
        f["vix_med20"] = v / v.rolling(20).median()
        f["vix_chg5"] = v / v.shift(5) - 1
    if credit is not None:
        b = credit.reindex(c.index).ffill(limit=3)
        f["baa10_chg20"] = b - b.shift(20)
    return f


def rules(f):
    a = {}
    for x in (0.03, 0.05, 0.07):
        a[f"dd63<-{int(x * 100)}%"] = f.dd63 <= -x
    for y in (0.02, 0.03):
        a[f"day<-{int(y * 100)}%"] = f.r1 <= -y
    for z in (0.04, 0.06):
        a[f"5d<-{int(z * 100)}%"] = f.r5 <= -z
    a["rv5/rv63>2 & r5<0"] = (f.rv5_63 > 2) & (f.r5 < 0)
    a["close<sma200"] = f.sma200 < 0
    a["close<sma50 & <sma200"] = (f.sma50 < 0) & (f.sma200 < 0)
    if "vix" in f:
        a["vix/med20>1.3"] = f.vix_med20 > 1.3
        a["vix>25"] = f.vix > 25
        a["vote2: dd63-5,5d-4,sma200,vix1.3"] = (
            (f.dd63 <= -0.05).astype(int) + (f.r5 <= -0.04) + (f.sma200 < 0) + (f.vix_med20 > 1.3)) >= 2
    if "baa10_chg20" in f:
        a["baa10 +0.3 in 20d"] = f.baa10_chg20 >= 0.3
    return {k: v.fillna(False) for k, v in a.items()}


def position(alarm):
    """1 = in the market over the NEXT session. Out from an alarm close until K alarm-free sessions pass."""
    last = pd.Series(np.where(alarm.values, np.arange(len(alarm)), np.nan), index=alarm.index).ffill()
    out = (np.arange(len(alarm)) - last) < K
    return (~out.fillna(False)).astype(float).shift(1).fillna(1.0)


def stop_position(o, h, l, c, x=0.02, k=5):
    """intraday-low stop: exit at prev_close*(1-x) (or the open if it gaps through), flat k sessions, back in at the
    close of the k-th. Returns the daily strategy return series and the in-market flag at each open."""
    pc = c.shift(1)
    ret = pd.Series(0.0, index=c.index)
    inm = pd.Series(1.0, index=c.index)
    flat_until = -1
    vals = list(zip(o.values, l.values, c.values, pc.values))
    for i, (oo, ll, cc, pp) in enumerate(vals):
        if i == 0 or not np.isfinite(pp):
            continue
        if i <= flat_until:
            inm.iloc[i] = 0.0
            if i == flat_until:     # back in at this close: no return today
                pass
            continue
        trig = pp * (1 - x)
        if ll <= trig:
            px = min(oo, trig)
            ret.iloc[i] = px / pp - 1 - (RC.per_fill(c.index[i], 'sell', 'SPY', '09:31' if px == oo else '15:59') if RC.REAL else COST)
            flat_until = i + k
        else:
            ret.iloc[i] = cc / pp - 1
    return ret, inm


def evaluate(r, pos, eps, c, label):
    """r: asset daily returns; pos: in-market weight held over each day (already lagged)."""
    sw = pos.diff().abs().fillna(0)
    pr = pos * r - (RC.switch_cost(pos.diff(), 'SPY', '15:59') if RC.REAL else sw * COST)
    if RC.REAL: print(RC.report(RC.switch_cost(pos.diff(), 'SPY', '15:59'), label)); pr = pr.dropna(); r, pos, c = r.reindex(pr.index), pos.reindex(pr.index), c.reindex(pr.index)   # align to priced days (REAL drops unpriced)
    if RC.PRE03:                                # ADVERSARIAL 11-09 #2: the three pre-2003 episodes the unpriced drop removed
        w = {a: f"{(1 + pr[a:b]).prod() - 1:+.3f}/{(1 + r[a:b]).prod() - 1:+.3f}" for a, b in (("1987-08-25", "1987-12-04"), ("1998-07-17", "1998-10-08"), ("2000-03-24", "2002-10-09"))}
        print(f"PRE03 {label}: strat/B&H {w}")
    return summarise(pr, r, pos, eps, c, label)


def summarise(pr, r, pos, eps, c, label, exit_days=None):
    eq = (1 + pr).cumprod()
    bh = (1 + r).cumprod()
    yrs = len(pr) / 252
    out = dict(det=label)
    caught, avoided = [], []
    for _, e in eps.iterrows():
        w = (pr.index > e.peak) & (pr.index <= e.trough)
        s_loss = (1 + pr[w]).prod() - 1
        b_loss = (1 + r[w]).prod() - 1
        avoided.append(1 - s_loss / b_loss if b_loss < 0 else np.nan)
        h = (pos.index > e.peak) & (pos.index <= e.half)
        caught.append(bool((pos[h] < 0.5).any()))
    out["n_ep"] = len(eps)
    out["caught_early"] = np.mean(caught) if caught else np.nan
    out["avoided_med"] = np.nanmedian(avoided) if avoided else np.nan
    out["avoided_p25"] = np.nanpercentile(avoided, 25) if avoided else np.nan
    starts = pos.index[(pos.diff() < 0).values] if exit_days is None else exit_days
    inside = np.zeros(len(starts), bool)
    for _, e in eps.iterrows():
        inside |= (starts > e.peak) & (starts <= e.trough)
    dd = c.reindex(starts) / c.rolling(252, min_periods=1).max().reindex(starts) - 1
    out["exits_yr"] = len(starts) / yrs
    out["false_yr"] = (~inside).sum() / yrs
    out["false_in5_10dip_yr"] = ((~inside) & (dd.values <= -0.05)).sum() / yrs
    out["out_frac"] = 1 - pos.mean()
    sh = lambda v: v.mean() / v.std() * np.sqrt(252) if v.std() > 0 else np.nan
    out["cagr"] = eq.iloc[-1] ** (1 / yrs) - 1
    out["cagr_bh"] = bh.iloc[-1] ** (1 / yrs) - 1
    out["sharpe"], out["sharpe_bh"] = sh(pr), sh(r)
    out["maxdd"], out["maxdd_bh"] = (eq / eq.cummax() - 1).min(), (bh / bh.cummax() - 1).min()
    mid = pr.index[len(pr) // 2]
    out["sh_h1"], out["sh_h2"] = sh(pr[pr.index < mid]), sh(pr[pr.index >= mid])
    out["shbh_h1"], out["shbh_h2"] = sh(r[r.index < mid]), sh(r[r.index >= mid])
    x20 = pr.index.year != 2020
    out["sh_x20"], out["shbh_x20"] = sh(pr[x20]), sh(r[x20])
    return out


def ml_alarm(F, y, years, first_year, groups=None):
    """walk-forward by calendar year: fit on all rows with year < Y-1 (embargo), predict year Y. Threshold: the train-set score
    quantile that makes the train alarm fraction equal the train label fraction."""
    p = pd.Series(np.nan, index=F.index)
    for Y in sorted(set(years[years >= first_year])):
        tr = (years < Y - 1) & y.notna()            # 1-year embargo: an episode labelled from a later half/trough
        te = years == Y
        if tr.sum() < 1000 or y[tr].sum() < 20:
            continue
        m = HistGradientBoostingClassifier(max_depth=3, max_iter=200, learning_rate=0.05, l2_regularization=1.0,
                                           random_state=0)
        m.fit(F[tr], y[tr])
        s_tr = m.predict_proba(F[tr])[:, 1]
        thr = np.quantile(s_tr, 1 - y[tr].mean())
        p[te] = (m.predict_proba(F[te])[:, 1] > thr).astype(float)
    return p


def label_early(idx, eps):
    y = pd.Series(0.0, index=idx)
    for _, e in eps.iterrows():
        y[(idx > e.peak) & (idx <= e.half)] = 1.0
    return y


def part_a():
    c = cboe("spx_daily_cboe", "spx").dropna()
    vix = cboe("vix_daily_cboe", "close")
    cr = cboe("fred_moodys_baa_aaa_daily", "baa_minus_10y")
    r = c.pct_change().fillna(0)
    eps = episodes(c)
    print(f"A: SPX {c.index[0].date()}..{c.index[-1].date()}  episodes >=10%: {len(eps)}  >=20%: {(eps.depth <= -0.2).sum()}")
    print(eps.assign(depth=eps.depth.round(3)).to_string(index=False))
    f = feats(c, vix, cr)
    rows = []
    for start, tag in (("1976-01-01", "1976+"), ("1991-01-01", "1991+")):
        m = c.index >= start
        e = eps[eps.peak >= start]
        for k, a in rules(f).items():
            if tag == "1976+" and any(s in k for s in ("vix", "baa")):
                continue
            rows.append(evaluate(r[m], position(a)[m], e, c[m], k) | dict(span=tag))
            rows.append(evaluate(r[m], position(a)[m], e[e.depth <= -0.2], c[m], k) | dict(span=tag + " >=20%"))
            rows.append(evaluate(r[m], position(a)[m], e[e.days <= 30], c[m], k) | dict(span=tag + " fast<=30d"))
    # ML: price-only 1976+ (train from 1975, predict 1985+), and price+VIX+credit 1991+ (predict 2000+)
    for cols, first, start, tag in ((["r1", "r5", "r20", "r63", "dd63", "dd252", "rv5", "rv20", "rv63", "rv5_63",
                                      "rv20_252", "sma50", "sma200", "skew20", "down_days10"], 1985, "1985-01-01",
                                     "1985+"),
                                    (list(f.columns), 2000, "2000-01-01", "2000+")):
        F = f[cols].copy()
        ok = F.notna().all(axis=1) if tag == "2000+" else F.notna().any(axis=1)
        F, yv = F[ok], label_early(c.index, eps)[ok]
        a = ml_alarm(F, yv, F.index.year.values, first).reindex(c.index)
        m = (c.index >= start) & a.notna()
        e = eps[eps.peak >= start]
        al = a.fillna(0).astype(bool)
        rows.append(evaluate(r[m], position(al)[m], e, c[m], f"GBM {len(cols)}f") | dict(span=tag))
        rows.append(evaluate(r[m], position(al)[m], e[e.depth <= -0.2], c[m], f"GBM {len(cols)}f") | dict(span=tag + " >=20%"))
        for k in ("dd63<-5%", "close<sma200", "5d<-4%"):
            rows.append(evaluate(r[m], position(rules(f)[k])[m], e, c[m], k) | dict(span=tag + " (same span)"))
    return pd.DataFrame(rows), eps


def part_b():
    P = pd.read_parquet(f"{REF}/stock_day_aggs_adj.parquet", columns=["date", "ticker", "o_adj", "h_adj", "l_adj", "c_adj"],
                        filters=[("ticker", "in", ETFS)])
    P["date"] = pd.to_datetime(P.date)
    vix = cboe("vix_daily_cboe", "close")
    cr = cboe("fred_moodys_baa_aaa_daily", "baa_minus_10y")
    rows, allf, ally, alleps = [], [], [], []
    per = {}
    for t, g in P.groupby("ticker"):
        g = g.set_index("date").sort_index()
        g = g[~g.index.duplicated()]
        c = g.c_adj
        if (c.index.to_series().diff().dt.days > 10).any():         # QQQ ticker gap: keep the longest clean run
            brk = np.r_[0, np.flatnonzero(c.index.to_series().diff().dt.days.values > 10), len(c)]
            k = int(np.argmax(np.diff(brk)))
            g = g.iloc[brk[k]:brk[k + 1]]
            c = g.c_adj
        r = c.pct_change().fillna(0)
        eps = episodes(c).assign(ticker=t)
        f = feats(c, vix, cr)
        per[t] = (g, c, r, eps, f)
        alleps.append(eps)
        ok = f.notna().all(axis=1)
        allf.append(f[ok].assign(ticker=t))
        ally.append(label_early(c.index, eps)[ok])
    eps_all = pd.concat(alleps, ignore_index=True)
    print(f"\nB: {len(per)} ETFs, episodes >=10%: {len(eps_all)}  >=20%: {(eps_all.depth <= -0.2).sum()}  "
          f"per ticker {eps_all.groupby('ticker').size().to_dict()}")
    # pooled ML, walk-forward by year from 2009 (train has 2004-2008)
    FA = pd.concat(allf)
    YA = pd.concat(ally)
    tick = FA.pop("ticker")
    key = pd.MultiIndex.from_arrays([tick.values, FA.index])
    FA.index, YA.index = key, key
    A = ml_alarm(FA, YA, key.get_level_values(1).year.values, 2009)
    names = list(rules(per["SPY"][4]).keys()) + ["GBM pooled", "intraday stop -2%/5d", "intraday stop -3%/10d"]
    acc = {n: [] for n in names}
    for t, (g, c, r, eps, f) in per.items():
        m = c.index >= "2009-01-01"
        e = eps[eps.peak >= "2009-01-01"]
        for k, a in rules(f).items():
            acc[k].append((r[m], position(a)[m], e, c[m]))
        a = A.xs(t, level=0).reindex(c.index).fillna(0).astype(bool)
        acc["GBM pooled"].append((r[m], position(a)[m], e, c[m]))
        for (x, kk), n in (((0.02, 5), "intraday stop -2%/5d"), ((0.03, 10), "intraday stop -3%/10d")):
            sr, inm = stop_position(g.o_adj, g.h_adj, g.l_adj, c, x, kk)
            acc[n].append((r[m], inm[m], e, c[m], sr[m]))
    for n, lst in acc.items():
        res = []
        for item in lst:
            rr, pp, e, cc = item[:4]
            if len(item) == 5:
                res.append(summarise(item[4], rr, pp, e, cc, n))
            else:
                res.append(evaluate(rr, pp, e, cc, n))
        d = pd.DataFrame(res)
        rows.append(dict(det=n, n_ep=int(d.n_ep.sum()),
                         caught_early=np.average(d.caught_early.fillna(0), weights=d.n_ep) if d.n_ep.sum() else np.nan,
                         avoided_med=d.avoided_med.median(), false_yr=d.false_yr.mean(),
                         false_in5_10dip_yr=d.false_in5_10dip_yr.mean(), out_frac=d.out_frac.mean(),
                         sharpe=d.sharpe.median(), sharpe_bh=d.sharpe_bh.median(),
                         maxdd=d.maxdd.median(), maxdd_bh=d.maxdd_bh.median(),
                         sh_better=int((d.sharpe > d.sharpe_bh).sum()), dd_better=int((d.maxdd > d.maxdd_bh).sum()),
                         n_tickers=len(d)))
    return pd.DataFrame(rows), eps_all


def main():
    pd.set_option("display.width", 250)
    pd.set_option("display.max_columns", 40)
    a, eps_a = part_a()
    cols = ["span", "det", "n_ep", "caught_early", "avoided_med", "avoided_p25", "exits_yr", "false_yr",
            "false_in5_10dip_yr", "out_frac", "cagr", "cagr_bh", "sharpe", "sharpe_bh", "sh_h1", "shbh_h1", "sh_h2",
            "shbh_h2", "sh_x20", "shbh_x20", "maxdd", "maxdd_bh"]
    print("\nA: SPX detectors (K=10 re-entry, 5bp/switch)\n", a[cols].round(3).to_string(index=False))
    b, eps_b = part_b()
    print("\nB: 22 ETFs pooled, 2009+ (medians across tickers; sh/dd_better = tickers beating buy-and-hold)\n",
          b.round(3).to_string(index=False))
    a.to_parquet("data/crash_detect_r1_spx.parquet")   # writes after both prints: a read-only rerun (real_rerun_b.sh) still logs B
    eps_a.to_parquet("data/crash_episodes_spx.parquet")
    b.to_parquet("data/crash_detect_r1_etf.parquet")
    eps_b.to_parquet("data/crash_episodes_etf.parquet")


if __name__ == "__main__":
    sys.exit(main())
