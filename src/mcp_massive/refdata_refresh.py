"""Daily incremental refresh of the data/refdata parquets that other seats read in place.

Runs inside the MCP container as a background task (no LLM). Twice a day, 06:30 and 17:10 ET,
Mon-Sun (idempotent: each step only fetches what is newer than the file already holds):
  stock_day_aggs_unadj.parquet  new sessions from /v2/aggs/grouped (adjusted=false), src='grouped'
  splits.parquet                full re-pull (~28k rows)
  benzinga_earnings_full / benzinga_guidance_full / benzinga_ratings_full   upsert last N days
  sec_filings_index_2010        upsert last 7 days (Form 4, 8-K, 10-Q, 10-K)
  short_interest_all            settlement dates newer than the file's max
  dividends_all                 upsert last 120 days of ex-dates + declared future ones
  earnings_options_implied_move 06:30 run only: rows for Benzinga events in the next 5 days (REST options snapshot)
  financials_bulk_v1            weekly full re-pull (Saturday run)
Files are replaced atomically (os.replace) so readers never see a partial parquet.
Status of the last run: /app/.cache/refdata_refresh_status.json
"""
import asyncio
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import httpx
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

logger = logging.getLogger("mcp_massive.refdata_refresh")
ET = ZoneInfo("America/New_York")
REF = os.environ.get("REFDATA_DIR", "/app/data/refdata")
STATUS = "/app/.cache/refdata_refresh_status.json"
BASE = "https://api.massive.com"
RUN_TIMES = ((6, 30), (17, 10))


def _key() -> str:
    return os.environ.get("MASSIVE_API_KEY", "") or os.environ.get("POLYGON_API_KEY", "")


def _client() -> httpx.Client:
    return httpx.Client(timeout=180.0, headers={"Authorization": f"Bearer {_key()}"})


def _get(c: httpx.Client, url: str, params=None) -> dict:
    for a in range(6):
        r = c.get(url, params=params)
        if r.status_code == 429:
            time.sleep(3 + 3 * a)
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError("rate limited: " + url)


def _pull(c: httpx.Client, path: str, params: dict) -> list:
    rows, url, p = [], BASE + path, dict(params)
    while url:
        j = _get(c, url, p)
        rows += j.get("results", [])
        url, p = j.get("next_url"), None
    return rows


def _atomic(df: pd.DataFrame, name: str) -> None:
    dst = os.path.join(REF, name)
    tmp = dst + ".tmp"
    df.to_parquet(tmp, index=False)
    os.chmod(tmp, 0o644)
    os.replace(tmp, dst)


def _upsert(name: str, new: pd.DataFrame, key: list, since_col: str = None, since: str = None) -> int:
    """Arrow-native (the old pandas version peaked >16GB on the 8M-row filings file and OOM-killed
    the whole container: 2026-10-06 17:21 and 2026-10-07 06:30 ET). Keeps old rows with
    since_col < since (or all when no since), appends `new`, drops old rows whose key is in `new`,
    then stable-sorts by the first present date-like column."""
    path = os.path.join(REF, name)
    old = pq.read_table(path)
    sch = old.schema
    nt = pa.Table.from_pandas(new.reset_index(drop=True), preserve_index=False)
    cols = []
    for f in sch:
        if f.name in nt.column_names:
            cols.append(nt[f.name].cast(f.type, safe=False))
        else:
            cols.append(pa.nulls(nt.num_rows, f.type))
    nt = pa.Table.from_arrays(cols, schema=sch)
    if since_col and since:
        old = old.filter(pc.less(old[since_col].cast(pa.string()), since))

    def _k(t):
        parts = [t[c].cast(pa.string()) for c in key]
        return pc.binary_join_element_wise(*parts, "\x1f") if len(parts) > 1 else parts[0]

    nk = pc.unique(_k(nt))
    old = old.filter(pc.invert(pc.is_in(_k(old), value_set=nk)))
    # new itself may hold duplicate keys: keep the last of each
    kn = _k(nt).to_pandas()
    keep_idx = pa.array((~kn.duplicated(keep="last")).to_numpy())
    nt = nt.filter(keep_idx)
    out = pa.concat_tables([old, nt])
    sort_cols = [c for c in ("date", "filing_date", "settlement_date", "ex_dividend_date", "published_at") if c in out.column_names][:1]
    if sort_cols:
        out = out.take(pc.sort_indices(out, sort_keys=[(sort_cols[0], "ascending")]))
    dst, tmp = path, path + ".tmp"
    pq.write_table(out, tmp, compression="zstd")
    os.chmod(tmp, 0o644)
    os.replace(tmp, dst)
    return len(new)


def _trading_days_missing(last: str) -> list:
    import pandas_market_calendars as mcal
    now = datetime.now(ET)
    end = now.date() if now.hour >= 17 else (now.date() - timedelta(days=1))
    sched = mcal.get_calendar("NYSE").valid_days(
        start_date=(datetime.fromisoformat(last) + timedelta(days=1)).date().isoformat(),
        end_date=end.isoformat())
    return [d.strftime("%Y-%m-%d") for d in sched]


def _day_aggs(c: httpx.Client) -> str:
    name = "stock_day_aggs_unadj.parquet"
    path = os.path.join(REF, name)
    last = pc.max(pq.read_table(path, columns=["date"])["date"]).as_py()
    days = _trading_days_missing(last)
    if not days:
        return f"day_aggs up to date ({last})"
    frames = []
    for d in days:
        j = _get(c, f"{BASE}/v2/aggs/grouped/locale/us/market/stocks/{d}", {"adjusted": "false"})
        r = j.get("results", [])
        if not r:
            continue
        df = pd.DataFrame(r).rename(columns={"T": "ticker", "o": "o", "h": "h", "l": "l", "c": "c", "v": "v", "n": "transactions"})
        df["date"] = d
        frames.append(df[["date", "ticker", "o", "h", "l", "c", "v", "transactions"]])
    if not frames:
        return f"day_aggs: no grouped data yet for {days}"
    new = pd.concat(frames)
    new["transactions"] = new["transactions"].fillna(0).astype("int64")
    new["v"] = new["v"].astype("float64")
    pf = pq.ParquetFile(path)
    sch = pf.schema_arrow
    tmp = path + ".tmp"
    with pq.ParquetWriter(tmp, sch, compression="zstd") as w:
        for b in pf.iter_batches(batch_size=2_000_000):
            w.write_table(pa.Table.from_batches([b], schema=sch))
        w.write_table(pa.Table.from_pandas(new, schema=sch, preserve_index=False))
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)
    return f"day_aggs +{len(new)} rows for {days[0]}..{days[-1]}"


def _benzinga(c: httpx.Client, ep: str, name: str, key: list, days: int, datecol="date") -> str:
    since = (datetime.now(ET).date() - timedelta(days=days)).isoformat()
    rows = _pull(c, f"/benzinga/v1/{ep}", {"limit": 50000, f"{datecol}.gte": since, "sort": f"{datecol}.asc"})
    if not rows:
        return f"{ep}: none"
    n = _upsert(name, pd.DataFrame(rows), key, datecol, since)
    return f"{ep} upsert {n} rows since {since}"


def _filings(c: httpx.Client) -> str:
    since = (datetime.now(ET).date() - timedelta(days=7)).isoformat()
    frames = []
    for ft in ("10-K", "10-Q", "8-K", "4"):
        rows = _pull(c, "/stocks/filings/vX/index", {"form_type": ft, "filing_date.gte": since, "limit": 50000})
        if rows:
            frames.append(pd.DataFrame(rows))
    if not frames:
        return "filings: none"
    n = _upsert("sec_filings_index_2010.parquet", pd.concat(frames), ["accession_number", "form_type", "cik"], "filing_date", since)
    return f"filings upsert {n} since {since}"


def _keep_first_times(df: pd.DataFrame, path: str) -> pd.DataFrame:
    """The vendor can re-date an article it already published (64444563, 2026-12-28: 10:08:57Z became 13:30:56Z).
    An (article_id, ticker) the file already holds keeps the published_at it was stored with."""
    old = pq.read_table(path, columns=["ticker", "published_at", "article_id"])
    old = old.filter(pc.is_in(old["article_id"].cast(pa.string()), value_set=pa.array(df["article_id"].unique(), pa.string())))
    first = {(a, t): p for t, p, a in zip(*(old[c].to_pylist() for c in ("ticker", "published_at", "article_id")))}
    df = df.copy()
    df["published_at"] = [first.get((a, t), p) for t, p, a in zip(df["ticker"], df["published_at"], df["article_id"])]
    return df


def _benzinga_news(c: httpx.Client) -> str:
    """(ticker, published_at ms UTC, article_id) per Benzinga article, for pods that can only read /mnt/nas.
    History from the flatfile corpus (to 2026-08-20) was built once; this tops it up from REST."""
    name = "benzinga_news_ticker_ts.parquet"
    path = os.path.join(REF, name)
    last = pc.max(pq.read_table(path, columns=["published_at"])["published_at"]).as_py()
    since = (pd.Timestamp(last, unit="ms") - pd.Timedelta(days=2)).strftime("%Y-%m-%d")
    rows = []
    url, p = BASE + "/benzinga/v2/news", {"published.gte": since, "limit": 5000, "sort": "published.asc"}
    while url:
        j = _get(c, url, p)
        for a in j.get("results", []):
            ts = int(pd.Timestamp(a["published"]).value // 1_000_000)
            for t in a.get("tickers") or []:
                rows.append((t, ts, str(a["benzinga_id"])))
        url, p = j.get("next_url"), None
    if not rows:
        return f"news: none since {since}"
    df = _keep_first_times(pd.DataFrame(rows, columns=["ticker", "published_at", "article_id"]), path)
    n = _upsert(name, df, ["article_id", "ticker"])
    return f"news upsert {n} ticker-rows since {since}"


def _short_interest(c: httpx.Client) -> str:
    path = os.path.join(REF, "short_interest_all.parquet")
    last = pc.max(pq.read_table(path, columns=["settlement_date"])["settlement_date"]).as_py()
    rows = _pull(c, "/stocks/v1/short-interest", {"limit": 50000, "settlement_date.gt": last, "sort": "settlement_date.asc"})
    if not rows:
        return f"short_interest up to date ({last})"
    old = pd.read_parquet(path)
    out = pd.concat([old, pd.DataFrame(rows)], ignore_index=True).drop_duplicates(["ticker", "settlement_date"], keep="last")
    _atomic(out, "short_interest_all.parquet")
    return f"short_interest +{len(rows)} rows after {last}"


def _dividends(c: httpx.Client, since: str = None) -> str:
    """The vendor lists some payments weeks late (19 with ex-date 2026-11-12 first appeared 2026-12-23) and corrects
    amounts, so the last 120 days of ex-dates are read again each time."""
    since = since or (datetime.now(ET).date() - timedelta(days=120)).isoformat()
    rows = _pull(c, "/v3/reference/dividends", {"limit": 1000, "ex_dividend_date.gte": since, "order": "asc", "sort": "ex_dividend_date"})
    held = pq.read_table(os.path.join(REF, "dividends_all.parquet"), columns=["ex_dividend_date"])["ex_dividend_date"]
    held = pc.sum(pc.greater_equal(held.cast(pa.string()), since)).as_py() or 0
    got = len({r["id"] for r in rows})
    if not rows or got < 0.95 * held:   # the held rows of the window are replaced, so a short pull would delete dividends
        raise RuntimeError(f"dividends since {since}: {got} pulled, {held} held; not written")
    n = _upsert("dividends_all.parquet", pd.DataFrame(rows), ["id"], "ex_dividend_date", since)
    return f"dividends upsert {n} since {since} ({got} ids, {held} held before)"


def _splits(c: httpx.Client) -> str:
    rows = _pull(c, "/v3/reference/splits", {"limit": 1000, "order": "asc", "sort": "execution_date"})
    if len(rows) < 20000:
        return f"splits: suspicious count {len(rows)}, not written"
    df = pd.DataFrame(rows)[["ticker", "execution_date", "split_from", "split_to", "id"]].drop_duplicates()  # cursor repeats rows across page edges
    if df.id.duplicated().any():
        return f"splits: {int(df.id.duplicated().sum())} ids with conflicting rows, not written"
    _atomic(df, "splits.parquet")
    return f"splits rewritten {len(df)}"


def _financials(c: httpx.Client) -> str:
    K3 = ["cik", "period_end", "timeframe"]
    out = []
    for tf in ("quarterly", "annual"):
        t = {}
        for ep in ("income-statements", "balance-sheets", "cash-flow-statements"):
            d = pd.DataFrame(_pull(c, f"/stocks/financials/v1/{ep}", {"timeframe": tf, "limit": 50000, "sort": "period_end.asc"}))
            d["ticker"] = d["tickers"].map(lambda x: ",".join(x) if isinstance(x, list) else x)
            t[ep] = d.drop(columns=["tickers"]).drop_duplicates(K3)
        i, b, cf = t["income-statements"], t["balance-sheets"], t["cash-flow-statements"]
        ic = [x for x in ["revenue", "operating_income", "consolidated_net_income_loss", "net_income_loss_attributable_common_shareholders", "basic_earnings_per_share", "diluted_earnings_per_share", "basic_shares_outstanding", "diluted_shares_outstanding", "ebitda"] if x in i]
        bc = [x for x in ["total_assets", "total_liabilities", "total_equity", "total_equity_attributable_to_parent", "total_current_assets", "total_current_liabilities", "cash_and_equivalents"] if x in b]
        cc = [x for x in ["net_cash_from_operating_activities", "dividends"] if x in cf]
        m = (i[K3 + ["ticker", "filing_date", "fiscal_year", "fiscal_quarter"] + ic]
             .merge(b[K3 + bc + ["filing_date"]].rename(columns={"filing_date": "filing_date_bs"}), on=K3, how="outer")
             .merge(cf[K3 + cc + ["filing_date"]].rename(columns={"filing_date": "filing_date_cf"}), on=K3, how="outer"))
        out.append(m)
    d = pd.concat(out)
    if len(d) < 200000:
        return f"financials: suspicious count {len(d)}, not written"
    _atomic(d, "financials_bulk_v1.parquet")
    return f"financials rewritten {len(d)}"


def _ndtr(x):
    import math
    return 0.5 * math.erfc(-x / math.sqrt(2.0))


def _straddle_iv(S, K, T, r, y):
    """BS ATM IV from a call+put straddle price (no dividends); NaN when unsolvable."""
    import math
    if not (S > 0 and K > 0 and T > 0 and y > 0) or y <= abs(S - K * math.exp(-r * T)):
        return float("nan")
    lo, hi = 1e-3, 5.0
    for _ in range(50):
        m = (lo + hi) / 2
        sq = m * math.sqrt(T)
        d1 = (math.log(S / K) + (r + m * m / 2) * T) / sq
        d2 = d1 - sq
        f = S * (2 * _ndtr(d1) - 1) - K * math.exp(-r * T) * (2 * _ndtr(d2) - 1)
        if f > y:
            hi = m
        else:
            lo = m
    return (lo + hi) / 2


def _options_implied_move(c: httpx.Client) -> str:
    """06:30 run only. For every Benzinga earnings row dated today..today+5d, one row keyed
    (ticker, asof_d=prior trading day) in earnings_options_implied_move.parquet, same columns as
    the historical build (last-trade day closes of the chain's ATM call+put, from the REST options
    snapshot, which at 06:30 still shows the prior session) plus bid/ask-mid straddle columns."""
    name = "earnings_options_implied_move.parquet"
    now = datetime.now(ET)
    if now.hour >= 12:
        return "skipped (06:30 run only)"
    today = now.date()
    ev = pd.read_parquet(os.path.join(REF, "benzinga_earnings_full.parquet"), columns=["ticker", "date"])
    ev = ev[(ev.date.astype(str) >= today.isoformat()) &
            (ev.date.astype(str) <= (today + timedelta(days=5)).isoformat())]
    tickers = sorted(set(ev.ticker.dropna()))
    if not tickers:
        return "no upcoming events"
    px = pd.read_parquet(os.path.join(REF, "stock_day_aggs_unadj.parquet"), columns=["date", "ticker", "c"],
                         filters=[("date", ">=", (today - timedelta(days=7)).isoformat())])
    asof = max(d for d in px.date.astype(str).unique() if d < today.isoformat())
    spots = px[px.date.astype(str) == asof].drop_duplicates("ticker").set_index("ticker").c
    ty = pd.read_parquet(os.path.join(REF, "treasury_yields_daily.parquet"), columns=["date", "yield_3_month"]).dropna()
    r = float(ty.sort_values("date").yield_3_month.iloc[-1]) / 100
    asof_ts = pd.Timestamp(asof)
    rows = []
    for t in tickers:
        S = spots.get(t)
        if S is None or not S > 0:
            continue
        try:
            res = _pull(c, f"/v3/snapshot/options/{t}",
                        {"limit": 250, "expiration_date.gte": (asof_ts + timedelta(days=1)).date().isoformat(),
                         "strike_price.gte": round(S * 0.8, 2), "strike_price.lte": round(S * 1.2, 2),
                         "sort": "expiration_date", "order": "asc"})
        except Exception:
            continue
        leg = {}
        for o in res:
            d, day, q = o.get("details", {}), o.get("day", {}), o.get("last_quote", {})
            if not day.get("volume") or not day.get("close"):
                continue
            leg[(d["expiration_date"], d["strike_price"], d["contract_type"])] = (
                day["close"], day["volume"], (q.get("bid"), q.get("ask")))
        exps = sorted({e for (e, k, ct) in leg if (e, k, "call") in leg and (e, k, "put") in leg})
        row = {"ticker": t, "asof_d": asof_ts, "d0": asof_ts, "spot": float(S)}
        n = 0
        for e in exps:
            ks = [k for (ee, k, ct) in leg if ee == e and ct == "call" and (e, k, "put") in leg]
            if not ks:
                continue
            n += 1
            if n > 2:
                break
            k = min(ks, key=lambda x: abs(x - S))
            (cc, cv, (cb, ca)), (pp, pv, (pb, pa_)) = leg[(e, k, "call")], leg[(e, k, "put")]
            dte = (pd.Timestamp(e) - asof_ts).days
            y = cc + pp
            row.update({f"exp{n}": pd.Timestamp(e), f"k{n}": float(k), f"c{n}": cc, f"p{n}": pp,
                        f"cvol{n}": float(cv), f"pvol{n}": float(pv), f"dte{n}": float(dte),
                        f"straddle{n}": y, f"straddle{n}_pct": y / S,
                        f"iv{n}": _straddle_iv(S, k, dte / 365, r, y), f"k{n}_dist_pct": k / S - 1})
            if cb and ca and pb and pa_:
                mid = (cb + ca) / 2 + (pb + pa_) / 2
                row[f"straddle_mid{n}"] = mid
                row[f"straddle_mid{n}_pct"] = mid / S
        rows.append(row)
    if not rows:
        return "no rows built"
    new = pd.DataFrame(rows)
    old = pd.read_parquet(os.path.join(REF, name))
    out = pd.concat([old, new], ignore_index=True).drop_duplicates(["ticker", "asof_d"], keep="last")
    _atomic(out.sort_values("asof_d", kind="stable").reset_index(drop=True), name)
    return f"implied_move asof {asof}: {len(new)} rows ({int(new.exp1.notna().sum())} with a pair) of {len(tickers)} tickers"


def run_once() -> dict:
    res = {}
    steps = [
        ("day_aggs", _day_aggs),
        ("splits", _splits),
        ("benzinga_earnings", lambda c: _benzinga(c, "earnings", "benzinga_earnings_full.parquet", ["benzinga_id"], 45)),
        ("benzinga_guidance", lambda c: _benzinga(c, "guidance", "benzinga_guidance_full.parquet", ["benzinga_id"], 45)),
        ("benzinga_ratings", lambda c: _benzinga(c, "ratings", "benzinga_ratings_full.parquet", ["benzinga_id"], 10)),
        ("benzinga_news", _benzinga_news),
        ("filings", _filings),
        ("short_interest", _short_interest),
        ("dividends", _dividends),
        ("options_implied_move", _options_implied_move),
    ]
    if datetime.now(ET).weekday() == 5:
        steps.append(("financials", _financials))
    with _client() as c:
        for name, fn in steps:
            t0 = time.time()
            try:
                res[name] = {"ok": True, "msg": fn(c), "s": round(time.time() - t0, 1)}
            except Exception as e:
                logger.exception("refdata_refresh %s failed", name)
                res[name] = {"ok": False, "msg": str(e)[:300], "s": round(time.time() - t0, 1)}
    res["_finished_utc"] = datetime.now(timezone.utc).isoformat()
    try:
        with open(STATUS, "w") as f:
            json.dump(res, f)
        os.chmod(STATUS, 0o644)
    except Exception:
        pass
    return res


def _next_run(now: datetime) -> datetime:
    cands = []
    for d in (0, 1):
        for h, m in RUN_TIMES:
            t = (now + timedelta(days=d)).replace(hour=h, minute=m, second=0, microsecond=0)
            if t > now:
                cands.append(t)
    return min(cands)


async def run_forever() -> None:
    while True:
        now = datetime.now(ET)
        nxt = _next_run(now)
        await asyncio.sleep(max(1.0, (nxt - now).total_seconds()))
        try:
            res = await asyncio.to_thread(run_once)
            logger.info("refdata_refresh done: %s", {k: (v["ok"] if isinstance(v, dict) else v) for k, v in res.items()})
        except Exception:
            logger.exception("refdata_refresh crashed")
