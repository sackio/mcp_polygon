"""Served datasets and vendor paths whose per-share or share-count fields are NOT on one split basis (asked by
quantum-navigator 81397966, 2026-12-24). raw = shares of the row's own day; restated = moved to a later split's basis
(checked on NVDA 10:1 2024-06-10, AAPL 4:1 2020). Run it: checks every name/field against the served registry, writes the json."""
import json, os, urllib.request
X = "own"      # every field listed is in the row's own day's shares
DATASETS = {
 "stock_day_aggs_unadj_pit_v1": "o h l c v", "api_day_aggs_unadj": "o h l c v vw", "nbbo": "*", "tape_stocks_trades": "*",
 "tape_stocks_quotes": "*", "tape_stocks_minute_aggs": "*", "options_nbbo": "*", "tape_options_trades": "*",
 "tape_options_minute_aggs": "*", "total_returns_daily_v1": "close volume div_cash mcap_shares",
 "stock_spread_index_events_v1": "close_auction_price close_auction_size", "pit_universe_top1000_v1": "median_close",
 "us_trading_halts": "pauseThresholdPrice", "earnings_event_bars_events": "atr20_abs base_vol20 gap",
 "earnings_implied_move_1545": "spot strike call_close put_close straddle",
 "option_nbbo_t91": "strike price size prem spot bid_price bid_size ask_price ask_size",
 "massive_rest_option_contracts": "strike_price shares_per_contract",
 "dividends_pit_v1": "cash_amount row_json", "dividends_hist_v1": "cash_amount", "etf_dividends_proxyset": "cash_amount",
 "api_dividends": "cash_amount", "short_interest_pit_v1": "short_interest row_json", "api_short_interest": "short_interest avg_daily_volume",
 "fundamentals_asfiled_v1": "shares_outstanding diluted_wavg_shares eps_diluted_q",
 "fundamentals_pit_v1": "shares_outstanding diluted_wavg_shares eps_diluted_q", "api_xbrl_facts": "*",
 "ticker_details_pit_v1": "share_class_shares_outstanding weighted_shares_outstanding",
 "ticker_details_snapshot": "share_class_shares_outstanding weighted_shares_outstanding",
 "ticker_details_snapshot_v2": "share_class_shares_outstanding weighted_shares_outstanding",
 "letf_shares_monthly_v1": "share_class_shares_outstanding weighted_shares_outstanding",
 "spdr_nav_history_vintages": "nav shares_outstanding shares_change",
 "sec_13f_institutional_v1": "inst_shares shares_outstanding d_inst_shares",
 "sec_insider_nonderiv": "shares price shares_owned_after price_clean", "api_form4": "*",
 "ibkr_shortable_vintages": "available available_capped", "iborrowdesk_daily_v1": "available high_available low_available open_available",
 "ipos": "final_issue_price lowest_offer_price highest_offer_price min_shares_offered max_shares_offered shares_outstanding lot_size",
 "ipos_vintages_v1": "final_issue_price lowest_offer_price highest_offer_price min_shares_offered max_shares_offered shares_outstanding lot_size",
 "api_ipos": "final_issue_price lowest_offer_price highest_offer_price min_shares_offered max_shares_offered shares_outstanding lot_size",
 "ipo_events_v1": "final_issue_price", "exchange_listing_notices_v2": "price sharesOffered",
 "mind_event": "price_target", "mind_events_v1": "payload", "mind_earnings_factors_vintages_v1": "expectation threshold_text",
}
EPS = "restated: past EPS is moved to the split basis at capture (NVDA 2024-02-21 reads 0.516, reported 5.16)"
RAT = ("price_target previous_price_target adjusted_price_target previous_adjusted_price_target",
       "price_target, previous_price_target raw; adjusted_* restated for later splits (NVDA 2024-05-23: 1260 / 126)")
OI = ("contracts at the close of the session BEFORE date. A whole-number forward split (2:1, 8:1) multiplies the count from the row after the "
      "split-day row: SNDK 8:1 on 2026-11-20 reads 1,115,206 on 11-20, 8,416,044 on 11-23. Whole-number forward splits 2022-10 on: 88 of 91 jumped on the "
      "next row, 0 on the split-day row. Reverse and fractional splits do NOT change the count (the contract's deliverable changes): do not scale them")
OIC = ("open_interest is for the close of oi_session; the contract's terms, underlying_price and day_* are as captured about 08:00 ET the next session. "
       "The oi_session just before a split therefore shows post-split strikes and price (SNDK 2026-11-19: price 87.28, 250 new contracts, open interest 0)")
MIXED = {
 "options_oi_underlying_v2": ("call_oi put_oi total_oi", OI), "options_oi_underlying_daily_v1": ("call_oi put_oi total_oi", OI),
 "options_oi_contract_daily_v1": ("strike open_interest underlying_price day_volume day_close", OIC), "options_oi_rank_pit_v1": ("strike open_interest", OIC),
 "ratios_pit_v1": ("close shares float_shares_est dividend_cash short_interest diluted_wavg_shares eps_ttm_ya eps_growth short_interest_pct_float",
   "close, shares, float_shares_est, dividend_cash are on the row day's basis; short_interest, diluted_wavg_shares, eps_ttm_ya keep their older report's basis, so eps_growth and short_interest_pct_float are WRONG after a split"),
 "mcap_daily_pit_v1": ("close shares float_shares_est float_close", "shares, float_shares_est follow the row day's basis; float_close stays on the float date's"),
 "historical_caps": ("unadj_close shares", "unadj_close raw; shares can be pre-split (NVDA 2024-06-30: multiply by split_mult)"),
 "eps_ttm_asfiled_v1": ("eps_ttm own_period_val", "as filed; rows with rebased or basis_restated true are moved to the filing's basis"),
 "eps_ttm_pit_v2": ("actual_eps est_eps ttm_eps", EPS),
 "benzinga_earnings_full": ("actual_eps previous_eps estimated_eps eps_surprise", EPS),
 "benzinga_earnings_vintages_v1": ("actual_eps previous_eps estimated_eps eps_surprise", EPS),
 "benzinga_estimates_pit_v1": ("estimated_eps", EPS), "api_benzinga_earnings": ("actual_eps previous_eps estimated_eps eps_surprise", EPS),
 "benzinga_surprise_firstseen_v1": ("estimate actual surprise", "eps rows; basis is that of the capture"),
 **{n: ("max_eps_guidance min_eps_guidance previous_max_eps_guidance previous_min_eps_guidance estimated_eps_guidance", "basis not checked; treat like the EPS rows")
    for n in ("benzinga_guidance_full", "benzinga_guidance_vintages_v1", "api_benzinga_guidance")},
 **{n: RAT for n in ("benzinga_ratings_full", "benzinga_ratings_firstseen_v1", "benzinga_ratings_vintages_v1", "api_benzinga_ratings")},
 "benzinga_consensus_ratings_v1": ("consensus_price_target low_price_target high_price_target", "averages targets of different ages; basis mixed (NVDA low 0.35, high 515)"),
 "api_income_statements": ("basic_earnings_per_share diluted_earnings_per_share basic_shares_outstanding diluted_shares_outstanding",
   "basis of the LATEST filing carrying the period (NVDA quarter to 2024-01-28 reads 0.49; fundamentals_asfiled_v1 has 4.92)"),
 "insider_replay_scores": ("c", "restated to today's splits (AAPL 2016-02-03 reads 24.09, traded near 96)"),
 "macro42_signals_daily": ("price", "basis not checked"),
}
F4 = "transaction_shares transaction_price_per_share shares_owned_following_transaction"
MASSIVE = {
 "/v2/aggs/ticker/{ticker}/range/{n}/{unit}/{from}/{to}": ("o h l c v vw", X, "adjusted=false; replay refuses adjusted=true. O: tickers too"),
 "/v2/aggs/grouped/locale/us/market/stocks/{date}": ("o h l c v vw", X, "adjusted=false; replay refuses adjusted=true"),
 "/v1/open-close/{ticker}/{date}": ("open high low close volume afterHours preMarket", X, "adjusted=false; O: tickers too"),
 **{f"/v1/indicators/{k}/{{ticker}}": ("value", X, "adjusted=false; one window across a split mixes both bases") for k in ("sma", "ema", "macd", "rsi")},
 "/v3/trades/{ticker}": ("price size", X, ""), "/v3/quotes/{ticker}": ("bid_price ask_price bid_size ask_size", X, ""),
 "/v3/reference/dividends": ("cash_amount", X, ""),
 "/stocks/v1/dividends": ("cash_amount split_adjusted_cash_amount historical_adjustment_factor", "mixed", "cash_amount raw; the other two restated for later splits"),
 "/v3/reference/tickers/{ticker}": ("share_class_shares_outstanding weighted_shares_outstanding", X, ""),
 "/v3/reference/options/contracts": ("strike_price shares_per_contract", X, ""),
 "/v3/reference/options/contracts/{ticker}": ("strike_price shares_per_contract", X, ""),
 "/vX/reference/ipos": ("final_issue_price lowest_offer_price highest_offer_price min_shares_offered max_shares_offered shares_outstanding", X, ""),
 "/stocks/v1/short-interest": ("short_interest avg_daily_volume", X, ""), "/stocks/v1/short-volume": ("*", X, "every volume field"),
 "/stocks/filings/vX/form-4": (F4, X, ""), "/stocks/filings/vX/form-3": ("shares_owned", X, ""),
 "/stocks/filings/vX/13-F": ("shares_or_principal_amount voting_authority_sole voting_authority_shared voting_authority_none", X, ""),
 "/stocks/insiders/vX/activity": ("purchase_shares sale_shares net_shares", X, ""),
 "/etf-global/v1/constituents": ("shares_held", X, ""), "/options/v1/unusual-trades": ("price size", X, ""),
 "/benzinga/v1/earnings": ("actual_eps previous_eps estimated_eps eps_surprise", "mixed", EPS),
 "/benzinga/v1/guidance": ("max_eps_guidance min_eps_guidance previous_max_eps_guidance previous_min_eps_guidance estimated_eps_guidance", "mixed", "basis not checked"),
 "/benzinga/v1/ratings": (RAT[0], "mixed", RAT[1]),
 "/stocks/financials/v1/income-statements": MIXED["api_income_statements"][:1] + ("mixed", MIXED["api_income_statements"][1]),
}
EDGAR = {"/api/xbrl/companyfacts/CIK{cik}.json": ("*", X, "every fact in unit shares or USD/shares; a later filing's comparative repeats the period on its own basis"),
         "/api/xbrl/companyconcept/CIK{cik}/{taxonomy}/{concept}.json": ("*", X, "same")}
OTHER = {"finra /data/group/otcMarket/name/consolidatedShortInterest": "share counts", "finra_files /equity/regsho/daily/{file}": "volumes",
         "alphavantage /query (TIME_SERIES_DAILY)": "open high low close volume", "iborrowdesk /api/ticker/{ticker}": "available",
         "nasdaq_halts /rss.aspx": "PauseThresholdPrice"}
if __name__ == "__main__":
    s = json.load(urllib.request.urlopen("http://192.168.1.42:30791/registry", timeout=30)); D = s["datasets"]
    L = {d["name"]: set(d["schema"]) for d in json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "registry_v0.json")))["datasets"]}
    bad = []
    for n, f in {**DATASETS, **{k: v[0] for k, v in MIXED.items()}}.items():
        have = L.get(n) or set(D.get(n, {}).get("requests", {}).get("fields", []))
        if n not in D: bad.append((n, "not served"))
        elif f != "*" and set(f.split()) - have: bad.append((n, sorted(set(f.split()) - have)))
    print("datasets", len(DATASETS), "mixed", len(MIXED), "paths", len(MASSIVE) + len(EDGAR), "BAD", bad)
    for n in [n for n, f in DATASETS.items() if f == "*"]: print("*", n, D[n]["requests"].get("fields"))
    if not bad:
        j = {"registry_generation": s["registry_generation"], "datasets": [{"name": n, "basis": "own_day", "fields": f.split()} for n, f in DATASETS.items()]
             + [{"name": n, "basis": "mixed_or_restated", "fields": v[0].split(), "note": v[1]} for n, v in MIXED.items()],
             "paths": [{"source": src, "path": p, "fields": v[0].split(), "basis": "own_day" if v[1] == X else "mixed_or_restated", "note": v[2]}
                       for src, T in (("massive", MASSIVE), ("edgar", EDGAR)) for p, v in T.items()], "other_sources": OTHER}
        json.dump(j, open("/mnt/nas/data/code/forks/mcp_polygon/data/registry/raw_shares_1224.json", "w"), indent=1)
