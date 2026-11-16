"""regime_attr_states_v1 (coach B3, Ben #quantum-navigator 11-08 13:55: book x regime attribution): daily PIT states 2021-01-04 -> last
close. One row per date:
  vix_terc     VIX close vs EXPANDING terciles of all prior closes (vix_daily_cboe from 1990; edges use data up to and including t)
  spy_sma200   SPY adjusted close above / below its 200-session SMA (stock_day_aggs_adj c_adj)
  breadth_terc etf_trend_v2 sector_breadth_sma100 (share of SPDR sectors above their SMA100) vs EXPANDING terciles from 2004
Edges never see the future: expanding quantiles over history up to t. A state for close t is usable from the next session's open,
so available_at = next session 07:15 ET, as in regime_label_*_v2. qf train-fit binner (ETA 11-10) replaces the pandas expanding
quantile when it ships.
  python src/regime_attr_states.py   -> data/regime_attr_states_v1.parquet
"""
import numpy as np
import pandas as pd

PROJ = "/mnt/nas/data/code/forks/mcp_polygon/data/registry/builders/regime"  # massive takeover 11-15: PROJ/data -> refdata/regime
R = "/mnt/nas/data/code/forks/mcp_polygon/data/refdata/"


def terc(x, min_hist=250):
    lo, hi = x.expanding(min_hist).quantile(1 / 3), x.expanding(min_hist).quantile(2 / 3)
    return pd.Series(np.select([x <= lo, x > hi], ["low", "high"], "mid"), index=x.index).where(lo.notna())


def main():
    v = pd.read_parquet(R + "vix_daily_cboe.parquet").pipe(lambda d: d.set_index(pd.to_datetime(d.date)).close.sort_index())
    t = pd.read_parquet(R + "stock_day_aggs_adj.parquet", columns=["date", "ticker", "c_adj"], filters=[("ticker", "==", "SPY")])
    spy = t.assign(date=pd.to_datetime(t.date)).set_index("date").c_adj.sort_index()
    br = pd.read_parquet(f"{PROJ}/data/regime_label_etf_trend_v2.parquet", columns=["sector_breadth_sma100"]).sector_breadth_sma100
    br.index = pd.to_datetime(br.index)
    idx = spy.index[spy.index >= "2021-01-04"]
    out = pd.DataFrame(index=idx)
    out["vix"] = v.reindex(idx)
    out["vix_terc"] = terc(v).reindex(idx)
    out["spy_sma200"] = np.where(spy > spy.rolling(200).mean(), "above", "below")[spy.index >= "2021-01-04"]
    out["breadth"] = br.reindex(idx)
    out["breadth_terc"] = terc(br.dropna()).reindex(idx)
    nxt = pd.Series(idx[1:].append(pd.DatetimeIndex([idx[-1] + pd.offsets.BDay(1)])), index=idx)
    out["available_at"] = (nxt.dt.tz_localize("America/New_York") + pd.Timedelta(hours=7, minutes=15)).dt.tz_convert("UTC")
    out.index.name = "date"
    out.to_parquet(f"{PROJ}/data/regime_attr_states_v1.parquet")
    print(f"rows {len(out)} {idx[0].date()}..{idx[-1].date()} | nulls {out.isna().sum().to_dict()}")
    for c in ("vix_terc", "spy_sma200", "breadth_terc"):
        print(c, out[c].value_counts().to_dict())


if __name__ == "__main__":
    main()
