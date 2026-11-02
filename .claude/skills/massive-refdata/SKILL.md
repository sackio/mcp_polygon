---
name: massive-refdata
description: Query quantum-data's read-only reference-data MongoDB (ticker universe, ETF constituents, market caps, classification) via the massive/polygon MCP, and build a point-in-time universe without survivorship bias. Use whenever a backtest needs "what tickers existed/were in an index on date X" rather than today's list. Trigger phrases: survivorship bias, point in time universe, point-in-time, ticker universe, ETF constituents, ETF holdings, historical market cap, market cap history, sector classification, industry classification, index membership on a date, what was in the index, universe construction, tradeable universe, historical ticker list, ticker details, reference data, mongo query, refdata.
---

# massive-refdata

Read-only MongoDB access via `list_ref_collections`, `get_ref_collection_info`,
`query_ref_collection` (mcp__polygon__*). **Whitelisted to 6 collections in db `qf_feed`** —
this is the whole menu, nothing else is reachable through this MCP:

| collection | what it holds |
|---|---|
| `ticker_universe` | universe membership over time |
| `etf_constituents` | ETF holdings over time |
| `historical_caps` | market cap history |
| `sub_universe_classification` | sector/sub-universe classification |
| `ticker_details_cache` | cached per-ticker detail records |
| `polygon_trade_conditions` | trade condition code reference |

⛔ **Read-only is enforced in application code, not by the credential.** `query_ref_collection`
only exposes `find` semantics (filter/projection/sort/limit ≤500) and rejects
`$where`/`$function`/`$accumulator`/`$expr` in filters — there is no write path through this
tool, full stop.

## Point-in-time universe, not today's list

The whole reason these collections exist as *history*, not a snapshot: `ticker_universe` and
`etf_constituents` carry membership over time, not just current membership. A backtest that
queries "give me S&P 500 members" without a date filter and applies today's membership to
2015 data has survivorship bias baked in — dead/delisted/removed tickers silently vanish from
the sample, and the backtest looks better than any real strategy could have been. Filter by
whatever the collection's own time field is (check `get_ref_collection_info` for a sample
document first — the shape isn't documented anywhere else) before using membership as a
universe filter for a historical date.

## Sector, cap and liquidity — which field, and how it was derived

Asked for by the operator 2026-09-21; these three were reachable but undocumented.

**SECTOR comes from sector-ETF membership, and the row says so.**
`sub_universe_classification` carries `sector` plus `sector_source`. ⭐ Read `sector_source`
before trusting `sector` — it records HOW the sector was decided, and the two mechanisms have
very different reliability:
| `sector_source` | meaning |
|---|---|
| a sector-SPDR mapping | the ticker is a holding of a sector SPDR, and that ETF's GICS sector was assigned to it. XLK→Information Technology, XLF→Financials, XLE→Energy, XLV→Health Care, XLI→Industrials, XLP→Consumer Staples, XLY→Consumer Discretionary, XLU→Utilities, XLB→Materials, XLRE→Real Estate, XLC→Communication Services |
| `sic_proxy` | NO sector-SPDR holds it, so its SIC code was mapped to a GICS sector. **Approximate by construction** — the tail, not the core |
⇒ To build a sector cohort the way the operator described — from sector-ETF constituents —
query `etf_constituents` for the SPDR ticker as of your date and take its holdings. That is
the same path the classification itself walks, so you get the membership rather than a
derived label, and it is point-in-time.

**MARKET CAP**: `historical_caps` for the history, `sub_universe_classification` for the
PIT interval rows (`cap_tier` + `market_cap_usd`). `cap_tier` bands are mega ≥ $200B /
large $10B-200B / mid $2B-10B / small < $2B.
⛔ Do NOT blank-check `cap_tier` and read `market_cap_usd` beside it, or vice versa —
qf-search DERIVES the tier from the cap, so a blanked tier next to a live cap is re-derived
straight back. They move together or not at all.

**LIQUIDITY**: `avg_dollar_volume_20d`, a field on `ticker_universe` rows (20-day average
dollar volume). This is the liquidity screen — there is no separate liquidity collection.
Coverage is monitored: the daily `adv_coverage_monitor` leg reported min_coverage 99.44%
against a 98.0% floor on 2026-09-21.

⛔ **A FUND'S NULL SECTOR AND NULL CAP ARE DELIBERATE, NOT MISSING DATA.** Since 2026-09-20
an ETF, ETV or FUND — and since 2026-09-21 a PFD, UNIT, SP or WARRANT — carries `sector`,
`sector_source`, `cap_tier`, `market_cap_usd`, `cap_source` and `cap_quality` ALL null. An
exchange-traded fund has no GICS sector and no market cap of its own, and stamping one was a
real defect. `security_type` on the same row tells you which it is.
⇒ If you are ranking or cohorting and funds vanish, that is this rule working. If you want
funds IN your universe, select on `security_type`, not on a non-null cap.
⚠️ An ADRC is a real company reached through an ADR and KEEPS all six fields.

## What's explicitly NOT here

The 17 `*_records` pipeline-state collections (spec-023 staging, currently all **empty** — not
built yet, not "no data") and `qf_feed_signals_warmup_corpus_*`/`__90day_baseline_*`
(experiment snapshots) are deliberately excluded — quantum-data's call, not a gap to work
around. Sibling databases `quantum`/`quantum_predict`/`quantum_reactor` on the same Mongo
server belong to other teams and aren't reachable through this tool either.
