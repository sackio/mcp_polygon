"""analog-r1: daily point-in-time market-state panel for regime analogs (Ben #tradedesk-regime 2026-10-19 18:39: "understanding
what the market looks like in terms of historical similarities and analogs by any metrics that we have ... factor models ...
metrics of performance ... news macro metrics combinations thereof ... a probabilistic model of where those things went").
One row per SPY session; every state column is known by that session's 16:00 close. Column prefix = block:
  perf|  SPY trend, drawdown, realised vol, skew                    (crash_detect.feats)
  vol|   VIX level / vs own median, term, VVIX, SKEW, VX roll        (ext rm|)
  cred|  Baa-10y, HY/IG OAS (FRED, next-session), changes
  rate|  3m, 2y, 10y, 30y, curve slopes, 63d changes                (treasury_yields_daily, next-session)
  fac|   style/sector ETF returns relative to SPY, 21/63d; sector dispersion + correlation
  xa|    cross-asset correlations and relative moves                 (ext xa|)
  macro| claims, CPI, payrolls, retail sales first prints (ALFRED, on release date), WTI, broad USD, UMich sentiment
  fin|   financial-conditions indices NFCI/ANFCI/STLFSI4/KCFSI + 63d changes (fred_macro_vintages first prints)
  news|  market-wide Benzinga article count + tone, z vs trailing 252 sessions (coverage jumps 2021: never raw levels)
  pos|   CBOE put/call                                                (ext pf|/opt|)
Targets (fwd|, NEVER features): SPY forward return 5/21/63, forward max drawdown 21/63, forward realised vol 21.
  docker run --rm --cpus 4 --memory 8g --memory-swap 8g -v /mnt/nas/data/code:/code \
    -w /code/tradedesk/projects/regime 192.168.1.207:5050/vbt-env:2026-09-10-rust python src/analog_panel.py
"""
import sys
import warnings

import numpy as np
import pandas as pd

warnings.filterwarnings("ignore")
sys.path.insert(0, "src")
from crash_detect import REF, cboe, feats  # noqa: E402

ETF = ["SPY", "QQQ", "IWM", "IWD", "IWF", "MTUM", "USMV", "QUAL", "VLUE", "XLK", "XLF", "XLE", "XLV", "XLY", "XLP", "XLI",
       "XLU", "XLB", "TLT", "IEF", "GLD", "HYG", "LQD", "UUP", "EEM", "EFA", "DBC"]
SECT = ["XLK", "XLF", "XLE", "XLV", "XLY", "XLP", "XLI", "XLU", "XLB"]
EXT = ["rm|ath_dd", "rm|days_ath", "rm|vix_pct", "rm|vrp", "rm|term", "rm|vvix", "rm|skew", "rm|baa10", "rm|breadth",
       "rm|roll_yield", "rm|vx_basis", "rm|real10", "rm|be10", "pf|pc_all", "opt|pc_all_z20", "evt|ewma_vol", "evt|es99_10d",
       "hmm|markov_p", "xa|sect_corr63", "xa|corr_spy_tlt63", "xa|corr_spy_hyg63", "xa|corr_spy_gld63", "xa|absorption63",
       "xa|sect_disp20", "xa|hyg_spy_r20", "xa|eem_spy_r20", "xa|xlu_xly_r20"]


def nxt(s, idx):
    """a daily series published after the close: visible from the NEXT session"""
    s = s[~s.index.duplicated()].sort_index().dropna()
    return s.reindex(idx.union(s.index)).ffill(limit=5).reindex(idx).shift(1)


def released(df, date_col, val, idx, lag_days=1):
    """macro first print, visible from the session after its release date"""
    s = df.assign(d=pd.to_datetime(df[date_col]) + pd.Timedelta(days=lag_days)).groupby("d")[val].last().sort_index()
    return s.reindex(idx.union(s.index)).ffill().reindex(idx)


def vintage(series, idx):
    """first print of a fred_macro_vintages series, visible from the session after it was available. pit_floor rows carry a
    FLOOR, not a release date (the vintage archive starts later than the data): those get obs date + the series' median
    first-release lag measured on its real (non-floor) first prints."""
    V = pd.read_parquet(f"{REF}/fred_macro_vintages.parquet", filters=[("series", "==", series)])
    V["av"] = V.available_at.dt.tz_convert(None).dt.normalize()
    first = V.sort_values("av").drop_duplicates("date")
    real = first[~first.pit_floor]
    lag = (real.av - real.date).median() if len(real) else pd.Timedelta(days=7)
    first.loc[first.pit_floor, "av"] = first.date[first.pit_floor] + lag
    return released(first, "av", "value", idx)


def fwd_dd(c, h):
    v = c.values
    out = np.full(len(v), np.nan)
    for i in range(len(v) - h):
        out[i] = v[i + 1:i + 1 + h].min() / v[i] - 1
    return pd.Series(out, index=c.index)


def main():
    P = pd.read_parquet(f"{REF}/stock_day_aggs_adj.parquet", columns=["date", "ticker", "c_adj"], filters=[("ticker", "in", ETF)])
    P["date"] = pd.to_datetime(P.date)
    px = P.drop_duplicates(["date", "ticker"]).pivot(index="date", columns="ticker", values="c_adj").sort_index()
    c = px.SPY.dropna()
    idx = c.index
    vix, v3 = cboe("vix_daily_cboe", "close"), cboe("vix3m_daily_cboe", "close")
    F = pd.DataFrame(index=idx)

    f = feats(c, vix, cboe("fred_moodys_baa_aaa_daily", "baa_minus_10y"))
    for k in f:
        F[f"perf|{k}"] = f[k]
    F["perf|r63"] = c.pct_change(63)
    F["perf|r252"] = c.pct_change(252)
    F["vol|vix"] = vix.reindex(idx)
    F["vol|vix_term"] = (vix / v3).reindex(idx)
    F["vol|vix_med20"] = (vix / vix.rolling(20).median()).reindex(idx)
    ext = pd.read_parquet("data/panel/ext.parquet")
    for k in EXT:
        if k in ext:
            blk = {"rm": "vol", "pf": "pos", "opt": "pos", "evt": "vol", "hmm": "vol", "xa": "xa"}[k.split("|")[0]]
            if k in ("rm|baa10", "rm|real10", "rm|be10"):
                blk = "cred" if k == "rm|baa10" else "rate"
            F[f"{blk}|{k.split('|')[1]}"] = ext[k].reindex(idx)
    F["cred|baa10_chg63"] = F["cred|baa10"] - F["cred|baa10"].shift(63)
    for name, col, k in (("fred_hy_oas_daily", "hy_oas_pct", "hy_oas"), ("fred_ig_oas_daily", "ig_oas_pct", "ig_oas")):
        s = pd.read_parquet(f"{REF}/{name}.parquet").assign(date=lambda x: pd.to_datetime(x.date)).set_index("date")[col]
        F[f"cred|{k}"] = nxt(s, idx)
        F[f"cred|{k}_chg21"] = F[f"cred|{k}"] - F[f"cred|{k}"].shift(21)

    ty = pd.read_parquet(f"{REF}/treasury_yields_daily.parquet").assign(date=lambda x: pd.to_datetime(x.date)).set_index("date")
    for col, k in (("yield_3_month", "y3m"), ("yield_2_year", "y2"), ("yield_10_year", "y10"), ("yield_30_year", "y30")):
        F[f"rate|{k}"] = nxt(ty[col], idx)
    F["rate|s10_3m"] = F["rate|y10"] - F["rate|y3m"]
    F["rate|s10_2"] = F["rate|y10"] - F["rate|y2"]
    for k in ("y3m", "y10", "s10_3m"):
        F[f"rate|{k}_chg63"] = F[f"rate|{k}"] - F[f"rate|{k}"].shift(63)

    lr = np.log(px).diff()
    for t in ETF[1:]:
        for h in (21, 63):
            F[f"fac|{t}_rel{h}"] = (np.log(px[t]) - np.log(px.SPY)).diff(h).reindex(idx)
    F["fac|value_growth63"] = (np.log(px.IWD) - np.log(px.IWF)).diff(63).reindex(idx)
    F["fac|sect_disp63"] = (np.log(px[SECT]).diff(63)).std(axis=1).reindex(idx)
    F["fac|stock_bond_corr63"] = lr.SPY.rolling(63).corr(lr.TLT).reindex(idx)

    for name, col, k in (("fred_wti_daily", "wti_usd_bbl", "wti"),):
        s = nxt(pd.read_parquet(f"{REF}/{name}.parquet").assign(date=lambda x: pd.to_datetime(x.date)).set_index("date")[col], idx)
        F[f"macro|{k}_r63"] = np.log(s).diff(63)
    ic = pd.read_parquet(f"{REF}/alfred_icsa_first_print.parquet")
    claims = released(ic, "release_date", "first_print", idx)
    F["macro|claims_yoy"] = np.log(claims / claims.shift(252))
    F["macro|claims_chg13w"] = np.log(claims / claims.shift(63))
    cp = pd.read_parquet(f"{REF}/alfred_cpi_ppi_first_print.parquet")
    lab = pd.read_parquet(f"{REF}/alfred_labor_retail_first_print.parquet")
    for df, ser, k in ((cp, "CPIAUCSL", "cpi"), (lab, "PAYEMS", "payrolls"), (lab, "RSAFS", "retail"), (lab, "UNRATE", "unrate")):
        d = df[df.series == ser].sort_values("date")
        if d.empty:
            continue
        rd = "first_release_date"
        d = d.assign(yoy=np.log(d.first_print / d.first_print.shift(12)) if k != "unrate" else d.first_print - d.first_print.shift(12))
        F[f"macro|{k}_yoy"] = released(d.dropna(subset=["yoy"]), rd, "yoy", idx)

    for ser, k in (("NFCI", "nfci"), ("ANFCI", "anfci"), ("STLFSI4", "stlfsi"), ("KCFSI", "kcfsi")):
        v = vintage(ser, idx)
        F[f"fin|{k}"], F[f"fin|{k}_chg63"] = v, v - v.shift(63)
    F["cred|baa_aaa"] = vintage("BAA10Y", idx) - vintage("AAA10Y", idx)
    F["rate|be5"], F["rate|be5f5"], F["rate|real5"] = vintage("T5YIE", idx), vintage("T5YIFR", idx), vintage("DFII5", idx)
    F["macro|usd_r63"] = np.log(vintage("DTWEXBGS", idx)).diff(63)
    um = vintage("UMCSENT", idx)
    F["macro|umcsent"], F["macro|umcsent_chg252"] = um, um - um.shift(252)

    nb = pd.read_parquet(f"{REF}/benzinga_news_sentiment_daily.parquet", columns=["date_et", "n_articles", "tone_t"])
    nb["date_et"] = pd.to_datetime(nb.date_et)
    g = nb.groupby("date_et").agg(n=("n_articles", "sum"), tone=("tone_t", "mean"))
    n = nxt(np.log1p(g.n), idx)
    t = nxt(g.tone, idx)
    F["news|count_z"] = (n.rolling(5).mean() - n.rolling(252).mean()) / n.rolling(252).std()
    F["news|tone_z"] = (t.rolling(5).mean() - t.rolling(252).mean()) / t.rolling(252).std()

    r = np.log(c).diff()
    for h in (5, 21, 63):
        F[f"fwd|r{h}"] = c.shift(-h) / c - 1
    F["fwd|dd21"], F["fwd|dd63"] = fwd_dd(c, 21), fwd_dd(c, 63)
    F["fwd|rv21"] = r[::-1].rolling(21).std()[::-1].shift(-1) * np.sqrt(252)

    F = F.loc[F.index >= "1993-01-01"]
    F.index.name = "date"
    F.to_parquet("data/analog_panel_r1.parquet")
    cov = pd.DataFrame({"first": F.apply(lambda s: s.first_valid_index()), "last": F.apply(lambda s: s.last_valid_index()),
                        "nonnull": F.notna().mean().round(2)})
    cov["block"] = cov.index.str.split("|").str[0]
    print(f"panel {F.shape}  {F.index[0].date()}..{F.index[-1].date()}")
    print(cov.groupby("block").agg(cols=("nonnull", "size"), first_med=("first", "median"), last_min=("last", "min")).to_string())
    print("\nlatest-start columns:\n" + cov.sort_values("first").tail(12).to_string())
    print("\nstale (last < panel end - 7d):\n" + cov[cov["last"] < F.index[-1] - pd.Timedelta(days=7)].to_string())


if __name__ == "__main__":
    sys.exit(main())
