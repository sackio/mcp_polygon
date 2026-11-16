"""Real-cost pricing for ETF switch studies (coach 11-08 22:36; gate v1.2 rule 2; qf cost profile 2026-11-07.1 'real').

A fill pays the quoted half-spread at the fill time (half_spread_fraction 1.0, 0 bp beyond touch, slippage 0) plus SEC/CAT fees
from qf fees(alpaca_equity, dated). Quotes: massive NBBO-at-T service e34d1b5, file data/real_rerun_nbbo.csv (ask up-a4d34d0d,
delivered up-8f353e42): 20 ETFs x sessions 2003-09-10..2026-11-06 x {09:31, 15:59}. Auction legs (opg/cls) priced at the TOUCH
(navigator 11-08 22:44), i.e. this same quote at the cross time.

A fill with no usable quote is UNPRICED (NaN), never a fixed bps: status != ok, bid <= 0, crossed (ask < bid), or quote_age_s > 300.
Exception (massive 22:55): a 15:59 row on an early-close day carries the 13:00 close quote (age > 300); kept when the quote time is
12:59-13:00 ET. Callers report how many fills were unpriced and score on the priced subset (or report net as 'unpriced' for the day).

  hs = half_spread("SPY", "15:59")          # pd.Series date -> half-spread bps (NaN = unpriced)
  c = switch_cost(dpos, "SPY", "15:59")      # per-day cost as a return fraction for |dpos| traded; NaN where unpriced
"""
import functools
import os

import numpy as np
import pandas as pd

PROJ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
QFILE = f"{PROJ}/data/real_rerun_nbbo.csv"
MAXAGE = 300.0


@functools.lru_cache(maxsize=1)
def _quotes():
    d = pd.read_csv(QFILE)
    d["date"] = pd.to_datetime(d.date)
    qt = pd.to_datetime(d.quote_ts, utc=True, errors="coerce").dt.tz_convert("America/New_York")
    hm = qt.dt.hour * 100 + qt.dt.minute
    fresh = d.quote_age_s <= MAXAGE
    early = (d.time == "15:59") & (d.quote_age_s > MAXAGE) & hm.between(1259, 1300) & (qt.dt.normalize().dt.tz_localize(None) == d.date)
    ok = (d.status == "ok") & (fresh | early) & (d.bid > 0) & (d.ask >= d.bid)
    d["hs_bps"] = ((d.ask - d.bid) / (d.ask + d.bid) * 1e4).where(ok)
    return d


def half_spread(ticker, time="15:59"):
    d = _quotes()
    s = d[(d.contract == ticker) & (d.time == time)].set_index("date").hs_bps.sort_index()
    return s[~s.index.duplicated()]


@functools.lru_cache(maxsize=None)
def _fee_rate(date_int, side):
    import qf_bindings as q
    return q.fees("alpaca_equity", 1e6, 2e4, side, date=date_int)["total"] / 1e6


def fee_rate(dates, side="sell"):
    return pd.Series([_fee_rate(int(pd.Timestamp(x).strftime("%Y%m%d")), side) for x in dates], index=dates)


def switch_cost(dpos, ticker, time="15:59"):
    """dpos: pd.Series (date index) of signed position change as a fraction of equity. Returns the cost as a return fraction:
    |dpos| x half-spread + sells x SEC/CAT + buys x CAT. NaN on a trading day with no usable quote; 0 where nothing traded."""
    dpos = dpos.fillna(0.0)
    hs = half_spread(ticker, time).reindex(dpos.index)
    tr = dpos.ne(0)
    fs, fb = fee_rate(dpos.index[tr], "sell"), fee_rate(dpos.index[tr], "buy")
    fee = pd.Series(0.0, index=dpos.index)
    fee[tr] = np.where(dpos[tr] < 0, -dpos[tr] * fs, dpos[tr] * fb)
    if PRE03:                                   # ADVERSARIAL 11-09 #2: pre-2003-09-10 has no NBBO file -> pre-registered floor, never zero
        pre = hs.index < "2003-09-10"
        hs = hs.where(~pre | hs.notna(), pd.Series(np.where(hs.index < "2001-04-09", PRE03[0], PRE03[1]), index=hs.index))
    c = dpos.abs() * hs / 1e4 + fee
    return c.where(tr, 0.0)


def report(cost, label=""):
    """One line: fills, priced, unpriced (dates listed if few)."""
    n = int(cost.ne(0).sum() + cost.isna().sum()); u = cost.isna()
    return (f"REAL-COST {label}: {n} trade days, priced {n - int(u.sum())}, UNPRICED {int(u.sum())}"
            + (f" ({', '.join(x.strftime('%Y-%m-%d') for x in cost.index[u][:5])}{' ...' if u.sum() > 5 else ''})" if u.any() else ""))


def per_fill(d, side="sell", ticker="SPY", time="15:59"):
    """Scalar cost (return fraction per unit traded) of one fill on date d: half-spread + fee. NaN if unpriced."""
    d = pd.Timestamp(d).normalize()
    if getattr(d, "tzinfo", None) is not None:
        d = d.tz_localize(None)
    h = half_spread(ticker, time).get(d, np.nan)
    if PRE03 and h != h and d < pd.Timestamp("2003-09-10"):   # ADVERSARIAL 11-09 #2/#1: pre-registered pre-quote floor
        h = PRE03[0] if d < pd.Timestamp("2001-04-09") else PRE03[1]
    return h / 1e4 + _fee_rate(int(d.strftime("%Y%m%d")), side)


REAL = os.environ.get("REAL") == "1"
# REAL_PRE03="5,2": half-spread bp before decimalisation (2001-04-09) / 2001-04-09..2003-09-09 (no quote file); unset = NaN (unpriced)
PRE03 = tuple(float(x) for x in os.environ["REAL_PRE03"].split(",")) if os.environ.get("REAL_PRE03") else None
NOTE = ("REAL=1: cost = NBBO half-spread at the fill time (massive e34d1b5, data/real_rerun_nbbo.csv) + qf fees (profile 2026-11-07.1); "
        "no quote -> UNPRICED (NaN, excluded from stats, counted); intraday fills use the same-day 15:59 quote as the nearest measured "
        "quote (no quote at the fill minute) -- labelled approx")


def kernel_hs(bars, ticker="SPY"):
    """half_spread_bps for qf backtest: value i prices a fill at bar i+1's open (the kernel's one-bar shift). Quote = 09:31 if that
    open is before 12:00 ET else 15:59 (exact for open/close fills; approx for others, counted). Returns (list, unpriced_open_ns set,
    n_approx). The kernel treats NaN as the flat bps (0 in the real profile), so callers MUST drop trades in unpriced_open_ns."""
    o = pd.to_datetime(pd.Series(bars["open_ts_ns"]), utc=True).dt.tz_convert("America/New_York")
    hm = o.dt.hour * 100 + o.dt.minute
    am = hm < 1200
    day = o.dt.tz_localize(None).dt.normalize()
    h_am, h_pm = half_spread(ticker, "09:31"), half_spread(ticker, "15:59")
    v = np.where(am, h_am.reindex(day).values, h_pm.reindex(day).values)
    approx = int((~(hm.between(930, 935) | hm.between(1555, 1600))).sum())
    bad = _Bad(int(bars["open_ts_ns"][j]) for j in range(len(v)) if not np.isfinite(v[j]))
    bad.hs = {int(bars["open_ts_ns"][j]): float(v[j]) for j in range(len(v))}    # fill-bar open -> half-spread bps charged there
    return list(v[1:]) + [float("nan")], bad, approx


class _Bad(set):
    hs = None


def drop_unpriced(trades, bad, label=""):
    """Drops trades with an unpriced fill and prints the gross line beside net (coach 11-08 23:04: net >= gross on a strategy that
    trades => fills were priced at 0 -> the row is unpriced, not Y). gross per trade = net + half-spread charged at entry and exit."""
    keep = [t for t in trades if int(t["exec_entry_timestamp_ns"]) not in bad and (t.get("exec_exit_timestamp_ns") is None or int(t["exec_exit_timestamp_ns"]) not in bad)]
    print(f"REAL-COST {label}: trades {len(trades)}, priced {len(keep)}, UNPRICED {len(trades) - len(keep)}")
    hs = getattr(bad, "hs", None)
    if hs and keep:
        ch = np.array([hs.get(int(t["exec_entry_timestamp_ns"]), np.nan) + (hs.get(int(t["exec_exit_timestamp_ns"]), np.nan) if t.get("exec_exit_timestamp_ns") is not None else 0.0) for t in keep])
        net = np.array([t["pnl_pct"] for t in keep]) * 1e4
        print(f"REAL-COST {label}: per trade mean net {net.mean():+.2f} bp | half-spread charged {np.nanmean(ch):.2f} bp (min {np.nanmin(ch):.2f}) | "
              f"gross ~ {net.mean() + np.nanmean(ch):+.2f} bp | zero-charged trades {int((ch <= 0).sum())}"
              + ("  ** NET >= GROSS: UNPRICED **" if np.nanmean(ch) <= 0 else ""))
    return keep


UNPRICED = []   # path sims: (date, ticker, time) of fills with no usable quote
_PATH = {"n": 0, "cost": 0.0}


def _atexit_path_report():
    if _PATH["n"]:
        print(f"REAL-COST path fills {_PATH['n']}, mean cost {_PATH['cost'] / _PATH['n'] * 1e4:.2f} bp per unit traded"
              + ("  ** ZERO: UNPRICED **" if _PATH["cost"] <= 0 else ""))
        print(path_report("path"), flush=True)


import atexit
atexit.register(_atexit_path_report)


def path_fill(d, side="sell", legs=(("SPY", 1.0),), time="15:59"):
    """Path (compounding) sims, where a NaN would poison every later value: cost of one fill as a weighted sum over legs. A leg with
    no usable quote is recorded in UNPRICED and contributes 0 -- so a window is a REAL verdict only if it starts after the last
    UNPRICED date (path_report says which)."""
    tot = 0.0
    for tk, wt in legs:
        if wt == 0:
            continue
        c = per_fill(d, side, tk, time)
        if np.isfinite(c):
            tot += wt * c
        else:
            UNPRICED.append((pd.Timestamp(d).normalize(), tk, time))
    _PATH["n"] += 1; _PATH["cost"] += tot
    return tot


def path_report(label=""):
    if not UNPRICED:
        return f"REAL-COST {label}: all fills priced"
    ds = sorted({x[0] for x in UNPRICED})
    return (f"REAL-COST {label}: UNPRICED fill-legs {len(UNPRICED)} on {len(ds)} days {ds[0].date()}..{ds[-1].date()} "
            f"(tickers {sorted({x[1] for x in UNPRICED})}); a window is a real-cost verdict only if it starts after {ds[-1].date()}")
