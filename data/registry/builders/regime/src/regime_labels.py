"""regime-labels-v1: four daily point-in-time regime label series for per-regime book performance (Ben #tradedesk 2026-10-19
21:38-21:39 via coach: "factor model, etf trend, and macro based" + "cross index and sector iv too"). alpaca joins them to every
book's replay/live daily returns.
AS-OF RULE: the label on date D uses only data known by D's close: closes/IV indices of D itself; macro first prints from the
session AFTER their release (analog_panel.released / vintage); FRED/Treasury daily series from D+1 (analog_panel.nxt).
Rows already written are never rewritten: a rerun keeps every existing date and appends only new ones (append-only = no
revision even if an input is later revised). States are defined on fixed rules, nothing fitted.
  data/regime_label_etf_trend_v1.parquet  data/regime_label_factor_v1.parquet
  data/regime_label_macro_v1.parquet      data/regime_label_iv_v1.parquet   data/regime_label_iv_v2.parquet (sector IV in the state)
  docker run --rm --cpus 2 --memory 6g --memory-swap 6g -v /mnt/nas/data/code:/code -v /mnt/nas/data/code:/mnt/nas/data/code \
    -w /code/tradedesk/projects/regime 192.168.1.207:5050/vbt-env:2026-09-10-rust python src/regime_labels.py
"""
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, "src")
from analog_panel import REF, nxt, released, vintage  # noqa: E402

START = "2021-01-04"   # Ben #tradedesk 2026-10-19 22:00: "history should strive to go 2021 to present"
SECT = ["XLK", "XLF", "XLE", "XLV", "XLY", "XLP", "XLI", "XLU", "XLB", "XLC", "XLRE"]
FAC = {"momentum": "MTUM", "value": "VLUE", "quality": "QUAL", "lowvol": "USMV", "size": "IWM"}
GROUP = {"momentum": "momentum", "value": "value", "quality": "defensive", "lowvol": "defensive", "size": "size"}
OUT = "data/regime_label_{}_v1.parquet"
CORE = ["XLE", "XLF", "XLI", "XLK", "XLV"]   # the 5 sectors iv30_daily_panel holds on every day 2020-24 (gated panel)
SECTIV = [f"{REF}/sector_etf_iv_daily.parquet", "/mnt/store/zquantum/qf-data/refdata/sector_etf_iv_daily.parquet"]


def closes(tickers):
    s = pd.read_parquet(f"{REF}/stock_day_aggs_adj.parquet", columns=["date", "ticker", "c_adj"], filters=[("ticker", "in", tickers)])
    return s.assign(date=pd.to_datetime(s.date)).pivot_table(index="date", columns="ticker", values="c_adj").sort_index()


def cboe(name):
    s = pd.read_parquet(f"{REF}/{name}.parquet", columns=["date", "close"])
    return s.assign(date=pd.to_datetime(s.date)).drop_duplicates("date").set_index("date").close.astype(float).sort_index()


def qf_series(name, x, **params):
    """One qf_bindings scalar surface over a daily value series (the value rides in the close field; NaN = absent bar).
    Ben #tradedesk 10-24 07:53: bars/indicators/signals go through the library."""
    import qf_bindings as q
    s = q.Surface(name, {"ticker": "X", **params})
    st = s.init_state()
    ns = x.index.values.astype("datetime64[ns]").astype(np.int64)
    ins = [q.Input.bar_slice(dict(open_ts_ns=int(t), close_ts_ns=int(t) + 1, open=v, high=v, low=v, close=v, volume=1.0))
           for t, v in zip(ns, x.astype(float).values)]
    out = list(s.span(state=st, inputs=ins)) + list(s.drain(st))
    return pd.Series([np.nan if o is None else float(o[0] if isinstance(o, list) else o) for o in out[:len(x)]], index=x.index)


def etf_trend(px):
    """SPY trend (close vs its 100-session SMA) x SPY realised vol (21d, annualised, vs 15%). SMA and std from qf_bindings
    (talib:sma, talib:stddev); talib's std is population, so x sqrt(21/20) gives the sample std the rule was written on."""
    c = px.SPY.dropna()
    sma = qf_series("talib:sma", c, timeperiod=100)
    up = c >= sma
    rv = qf_series("talib:stddev", np.log(c).diff(), timeperiod=21, nbdev=1.0) * np.sqrt(21 / 20) * np.sqrt(252)
    hv = rv >= 0.15
    sec = px[[s for s in SECT if s in px]].reindex(c.index)
    ssma = pd.DataFrame({k: qf_series("talib:sma", sec[k].dropna(), timeperiod=100) for k in sec}).reindex(c.index)
    D = pd.DataFrame({"state": np.select([up & ~hv, up & hv, ~up & ~hv], ["up_calm", "up_volatile", "down_calm"], "down_volatile"),
                      "spy_vs_sma100": c / sma - 1, "spy_rv21": rv,
                      "sector_breadth_sma100": (sec >= ssma).sum(1) / sec.notna().sum(1)}, index=c.index)
    return D[sma.notna() & rv.notna()]


def etf_trend_pandas(px):
    """The pre-qf implementation, kept only for the old-vs-new diff (NOTES 10-24 qf-port)."""
    c = px.SPY
    up = c >= c.rolling(100).mean()
    rv = np.log(c).diff().rolling(21).std() * np.sqrt(252)
    hv = rv >= 0.15
    sec = px[[s for s in SECT if s in px]]
    D = pd.DataFrame({"state": np.select([up & ~hv, up & hv, ~up & ~hv], ["up_calm", "up_volatile", "down_calm"], "down_volatile"),
                      "spy_vs_sma100": c / c.rolling(100).mean() - 1, "spy_rv21": rv,
                      "sector_breadth_sma100": (sec >= sec.rolling(100).mean()).sum(1) / sec.notna().sum(1)})
    return D[c.rolling(100).mean().notna() & rv.notna()]


def roll(x, w, op, min_periods=None):
    """Trailing w-row window stat (op mean|median|...) on qf_bindings.rolling; NaN while fewer than min_periods (default w)
    finite inputs, as pandas .rolling(w, min_periods).<op>()."""
    import qf_bindings as q
    return pd.Series(q.rolling([float(v) for v in x.values], w, op=op, min_periods=min_periods), index=x.index)


def logret(x, k):
    """log(x_t / x_{t-k}) on qf_bindings.log_return; NaN when either end is absent, as np.log(x / x.shift(k))."""
    import qf_bindings as q
    return pd.Series(q.log_return([float(v) for v in x.values], k), index=x.index)


def factor(px):
    """leading style factor: the ETF with the highest 63-session return relative to SPY among MTUM/VLUE/QUAL/USMV/IWM;
    QUAL and USMV lead together as "defensive" (QUAL alone led only 10 of 513 sessions 2024-10+)."""
    rel = pd.DataFrame({k: logret(px[t] / px.SPY, 63) for k, t in FAC.items()})
    ok = rel.notna().all(1)
    D = rel.add_prefix("rel63_")
    D.insert(0, "state", rel.fillna(-np.inf).idxmax(1).map(GROUP))
    D["leader"] = rel.fillna(-np.inf).idxmax(1)
    D["lagging"] = rel.fillna(np.inf).idxmin(1)
    return D[ok]


def macro(idx):
    """growth x inflation quadrant. growth slowing = initial-claims 4-week mean above its 26-week mean (first prints);
    inflation rising = headline CPI yoy (first print) above its value 3 months earlier. Rates/credit carried as columns."""
    cl = pd.read_parquet(f"{REF}/alfred_icsa_first_print.parquet").sort_values("reference_week")
    cl = cl.assign(g=roll(cl.first_print, 4, "mean") / roll(cl.first_print, 26, "mean") - 1).dropna(subset=["g"])
    claims_gap = released(cl, "release_date", "g", idx)
    cp = pd.read_parquet(f"{REF}/alfred_cpi_ppi_first_print.parquet")
    cp = cp[cp.series == "CPIAUCSL"].assign(date=lambda x: pd.to_datetime(x.date)).set_index("date").sort_index()
    m = cp.first_print.asfreq("MS")
    yoy = logret(m, 12)
    cp = cp.assign(yoy=yoy, d3=yoy - yoy.shift(3)).dropna(subset=["d3"]).reset_index()
    cpi_yoy, cpi_d3 = released(cp, "first_release_date", "yoy", idx), released(cp, "first_release_date", "d3", idx)
    ty = pd.read_parquet(f"{REF}/treasury_yields_daily.parquet").assign(date=lambda x: pd.to_datetime(x.date)).set_index("date")
    y10, y2 = nxt(ty.yield_10_year, idx), nxt(ty.yield_2_year, idx)
    cred = vintage("BAA10Y", idx) - vintage("AAA10Y", idx)
    slow, hot = claims_gap > 0, cpi_d3 > 0
    D = pd.DataFrame({"state": np.select([~slow & ~hot, ~slow & hot, slow & hot], ["goldilocks", "reflation", "stagflation"], "slowdown"),
                      "claims_4w_vs_26w": claims_gap, "cpi_yoy": cpi_yoy, "cpi_yoy_chg3m": cpi_d3,
                      "y10": y10, "y10_chg63": y10 - y10.shift(63), "s2s10": y10 - y2, "baa_aaa": cred,
                      "baa_aaa_chg63": cred - cred.shift(63), "nfci": vintage("NFCI", idx)}, index=idx)
    return D[claims_gap.notna() & cpi_d3.notna()]


def iv(idx):
    """index implied vol: band of the 5-session mean VIX (<15 low, <20 mid, else high; the mean stops the label flapping on
    one close), with term-structure inversion (VIX >= VIX3M) overriding. Cross-index (VXN, RVX) and
    sector-ETF iv30 (iv30_daily_panel, ATM, only while the ETF is in the PIT top-100 by dollar volume) carried as columns."""
    vix, v3m = cboe("vix_daily_cboe").reindex(idx), cboe("vix3m_daily_cboe").reindex(idx)
    inv = vix >= v3m
    P = pd.read_parquet(f"{REF}/iv30_daily_panel.parquet", columns=["date", "ticker", "iv1", "iv2", "iv30"],
                        filters=[("ticker", "in", SECT)])
    P = P.assign(date=pd.to_datetime(P.date))
    sec = P.pivot_table(index="date", columns="ticker", values="iv30").reindex(idx)
    slope = (P.assign(s=P.iv2 - P.iv1).pivot_table(index="date", columns="ticker", values="s")).reindex(idx)
    v5 = roll(vix, 5, "mean")
    D = pd.DataFrame({"state": np.select([inv, v5 >= 20, v5 >= 15], ["inverted", "high", "mid"], "low"), "vix_mean5": v5,
                      "vix": vix, "vix_vix3m": vix / v3m, "vix9d_vix": cboe("vix9d_daily_cboe").reindex(idx) / vix,
                      "vxn_minus_vix": cboe("vxn_daily_cboe").reindex(idx) - vix, "rvx_minus_vix": cboe("rvx_daily_cboe").reindex(idx) - vix,
                      "sector_iv30_median": sec.median(1), "sector_iv30_dispersion": sec.std(1), "sector_iv_slope_median": slope.median(1),
                      "sector_iv_n": sec.notna().sum(1)}, index=idx)
    return D[vix.notna() & v3m.notna()]


def iv2(idx):
    """iv_v2 (coach 10-19 22:35: sector IV into the state). VIX >= VIX3M -> inverted; else sector IV level x dispersion over the
    fixed CORE 5: level = 5d mean of the median iv30 (>= 0.20 elevated), dispersion = 5d mean of std/median across CORE vs its
    trailing 252-session median (>= dispersed). CORE comes from sector_etf_iv_daily (quantum-data, all 11, ungated) where it
    has the date, else iv30_daily_panel (same basis, max diff 5.6e-6; all 5 CORE present 2020-24), so 2021-24 is not a
    proxy. All-11 level/dispersion/slope are columns from 2024-10-01 only (NaN before). Sector slope sign is not in the state:
    iv2 < iv1 on 49% of days, noise."""
    path = next((p for p in SECTIV if os.path.exists(p)), None)
    if path is None:
        print("WARN iv_v2 skipped: sector_etf_iv_daily not reachable from here", SECTIV)
        return None
    S = pd.read_parquet(path, columns=["date", "ticker", "iv1", "iv2", "iv30"]).assign(date=lambda x: pd.to_datetime(x.date))
    G = pd.read_parquet(f"{REF}/iv30_daily_panel.parquet", columns=["date", "ticker", "iv1", "iv2", "iv30"],
                        filters=[("ticker", "in", CORE)]).assign(date=lambda x: pd.to_datetime(x.date))
    A = pd.concat([G[G.date < S.date.min()], S[S.ticker.isin(CORE)]])
    core = A.pivot_table(index="date", columns="ticker", values="iv30").reindex(idx)
    lvl = roll(core.median(axis=1), 5, "mean")
    cv = roll(core.std(axis=1) / core.median(axis=1), 5, "mean")
    cvmed = roll(cv, 252, "median", min_periods=126)
    vix, v3m = cboe("vix_daily_cboe").reindex(idx), cboe("vix3m_daily_cboe").reindex(idx)
    allv = S.pivot_table(index="date", columns="ticker", values="iv30").reindex(idx)
    sl = S.assign(s=S.iv2 - S.iv1).pivot_table(index="date", columns="ticker", values="s").reindex(idx)
    hi, disp = lvl >= 0.20, cv >= cvmed
    D = pd.DataFrame({"state": np.select([vix >= v3m, hi & disp, hi, disp], ["inverted", "elevated_dispersed", "elevated_uniform",
                                         "calm_dispersed"], "calm_uniform"),
                      "vix": vix, "vix_vix3m": vix / v3m, "core_iv30_median5": lvl, "core_iv_cv5": cv, "core_iv_cv5_med252": cvmed,
                      "core_n": core.notna().sum(axis=1), "core_source": np.where(idx >= S.date.min(), "sector_etf_iv_daily", "iv30_daily_panel"),
                      "all_iv30_median": allv.median(axis=1), "all_iv30_dispersion": allv.std(axis=1),
                      "all_iv_slope_median": sl.median(axis=1), "all_n": allv.notna().sum(axis=1)}, index=idx)
    return D[vix.notna() & v3m.notna() & lvl.notna() & cvmed.notna()]


FF = {"smb": "size", "hml": "value", "rmw": "defensive", "cma": "defensive", "mom": "momentum"}


def factor_ff():
    """Factor-model regime (Ben #tradedesk-regime 10-27 10:53 "factor models included") on Ken French FF5 + momentum daily
    returns (refdata ff5_mom_daily, 1963+): leader = the factor with the highest 63-day cumulative log return, grouped as
    factor_v1 (rmw/cma -> defensive); stress = cross-factor median 21-day realised vol >= its trailing 252-day median ->
    "_stressed" else "_normal". Known by the close of date IF the factor returns were live; French publishes with a lag of
    1-3 months, so live use goes through factor_v1 (ETF proxies), and this file is for history and scoring (2004+)."""
    f = pd.read_parquet(f"{REF}/ff5_mom_daily.parquet")
    f = f.assign(d=pd.to_datetime(f.d)).set_index("d").sort_index()[list(FF)].astype(float)
    lr = np.log1p(f)
    cum = pd.DataFrame({k: roll(lr[k], 63, "sum") for k in FF})
    vol = pd.DataFrame({k: qf_series("talib:stddev", lr[k], timeperiod=21, nbdev=1.0) * np.sqrt(21 / 20) * np.sqrt(252) for k in FF})
    mv = vol.median(1)
    hi = mv >= roll(mv, 252, "median")
    ok = cum.notna().all(1) & roll(mv, 252, "median").notna()
    lead = cum.fillna(-np.inf).idxmax(1)
    D = cum.add_prefix("cum63_").join(vol.median(1).rename("factor_vol21_med"))
    D.insert(0, "state", lead.map(FF) + np.where(hi, "_stressed", "_normal"))
    D["leader"] = lead
    D["mom_cum21"] = roll(lr["mom"], 21, "sum")
    return D[ok & (D.index >= "2004-01-01")]


def weekly(px):
    """Weekly SPY regime (Ben #tradedesk-regime 10-27 10:52: micro and macro regimes, intraday/daily/weekly): the week's last
    adjusted close vs its 40-week SMA x 26-week realised vol of weekly log returns (annualised, vs 15%), both on qf_bindings
    (talib:sma, talib:stddev; population std x sqrt(26/25) = sample). Indexed by the week's last session; only complete
    weeks (W-FRI period end on or before the newest session). Known by the close of that session. History from 2004."""
    c = px.SPY.dropna()
    g = c.groupby(c.index.to_period("W-FRI"))
    w = pd.Series(g.last().values, index=pd.DatetimeIndex(g.apply(lambda x: x.index[-1]).values))
    w = w[g.last().index.end_time.normalize() <= c.index[-1]]
    sma = qf_series("talib:sma", w, timeperiod=40)
    rv = qf_series("talib:stddev", np.log(w).diff(), timeperiod=26, nbdev=1.0) * np.sqrt(26 / 25) * np.sqrt(52)
    up, hv = w >= sma, rv >= 0.15
    D = pd.DataFrame({"state": np.where(up, "up", "down") + np.where(hv, "_volatile", "_calm"),
                      "spy_vs_sma40w": w / sma - 1, "spy_rv26w": rv}, index=w.index)
    return D[sma.notna() & rv.notna() & (D.index >= "2004-01-01")]


def write(name, D, out=None, start=START):
    D = D[D.index >= start].copy()
    D.index.name = "date"
    D["asof"] = "known by close of date (see src/regime_labels.py)"
    path = (out or OUT).format(name)
    if os.path.exists(path):
        old = pd.read_parquet(path)
        D = pd.concat([old, D[~D.index.isin(old.index)]]).sort_index()
    D.to_parquet(path)
    n = D.state.value_counts()
    print(f"{name}: {D.index[0].date()}..{D.index[-1].date()} rows {len(D)}  " + "  ".join(f"{k} {v}" for k, v in n.items()))


def publish(src, dst, lag, month_lag=0):
    """Copy a label file with a real UTC available_at: 07:15 ET on the lag-th weekday after date (the CronJob's write time;
    lag 2 for the sector-IV lineage, whose input for t lands 21:30 ET on t+1). The rows are the source rows, unchanged."""
    D = pd.read_parquet(src).drop(columns="asof", errors="ignore")
    at = (D.index + pd.offsets.BDay(lag)).normalize() + pd.Timedelta(hours=7, minutes=15)
    if month_lag:
        at = (D.index + pd.offsets.MonthEnd(0) + pd.DateOffset(months=month_lag) + pd.offsets.BDay(1)).normalize() + pd.Timedelta(hours=7, minutes=15)
    # ns, not the index's us: a consumer's bare int64 cast fed to qf asof_avail (ns) read us as ns and joined the latest label to every day
    D["available_at"] = at.tz_localize("America/New_York").tz_convert("UTC").as_unit("ns")
    D.to_parquet(dst)
    print(f"{dst}: rows {len(D)} last {D.index[-1].date()} available_at {D.available_at.iloc[-1]}")


def main():
    px = closes(["SPY", *SECT, *FAC.values()])
    idx = px.SPY.dropna().index
    write("etf_trend", etf_trend(px), start="2004-01-01")   # 2004+ backfill 10-29 for indicators (long63/long74 per regime); rows >= 2021 unchanged
    write("factor", factor(px))
    write("weekly", weekly(px), start="2004-01-01")
    write("factor_ff", factor_ff(), start="2004-01-01")
    write("macro", macro(idx))
    write("iv", iv(idx))
    D = iv2(idx)
    if D is not None:
        write("iv", D, "data/regime_label_{}_v2.parquet")
    # v2/v3: same rows plus a machine-readable available_at (massive / crypto 10-20: replay gates on it). VIX labels move
    # to the name vix_v2 because iv_v2 is already the sector-IV series, which becomes iv_v3.
    for name in ("etf_trend", "factor", "macro", "weekly"):
        publish(OUT.format(name), f"data/regime_label_{name}_v2.parquet", 1)
    # ADVERSARIAL 11-04: French publishes 1-3 months late; lag 1 put a lookahead available_at on factor_ff_v2. Now
    # 07:15 ET on the first weekday 3 months after the row's month end (07-31 rows -> 2026-11-02): conservative PIT.
    publish(OUT.format("factor_ff"), "data/regime_label_factor_ff_v2.parquet", 1, month_lag=3)
    publish(OUT.format("iv"), "data/regime_label_vix_v2.parquet", 1)
    if os.path.exists("data/regime_label_iv_v2.parquet"):
        publish("data/regime_label_iv_v2.parquet", "data/regime_label_iv_v3.parquet", 2)


if __name__ == "__main__":
    sys.exit(main())
