#!/usr/bin/env python3
"""Classify every documented Massive (= Polygon.io) REST endpoint for an as-of-t replay mediator.

Source: Massive's own doc index https://massive.com/docs/llms.txt and each REST page's raw
.md (fetched sequentially, 0.3 s apart; parsed with src/mcp_massive/docs.py). WebSocket and
flat-file pages are skipped; REST overview/quickstart pages carry no `**Endpoint:**` and drop out.

Two layers:
  1. AUTO rules, decided from the parsed path/params/response fields (note starts "auto").
  2. JUDGED overrides, decided by hand from the doc text (note starts "judged"). Every row
     must be classified by one of the two -- the script fails loudly otherwise.

Classes:
  strip-only          rewrite params to t + strip rows by a known-at field gives the as-of answer
  needs-saved-copies  server returns only the current/revisable version; needs captures over time
  cant-serve-as-of-t  live state, no time dimension, no single-endpoint historical equivalent

Lags marked "(inferred)" are publication delays reasoned from the doc text or vendor practice,
not measured against the API.

Usage:
  python3 rest_asof_table.py [--cache DIR] [--out TSV] [--summary TXT]
"""
import argparse
import importlib.util
import os
import re
import sys
import time
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
REGISTRY = os.path.abspath(os.path.join(HERE, ".."))

_spec = importlib.util.spec_from_file_location("massive_docs", os.path.join(REPO, "src", "mcp_massive", "docs.py"))
docs = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(docs)

DELAY_S = 0.3
REST_PREFIX = docs.DOCS_BASE + "rest/"


# ---------------------------------------------------------------- fetch + parse

def fetch_pages(cache_dir=None):
    index = docs.get_index()
    urls = [e["url"] for e in index if e["url"].startswith(REST_PREFIX) and e["url"].endswith(".md")]
    pages = []
    for url in urls:
        slug = url[len(REST_PREFIX):-3]
        text = None
        cpath = os.path.join(cache_dir, slug.replace("/", "__") + ".md") if cache_dir else None
        if cpath and os.path.exists(cpath):
            with open(cpath) as fh:
                text = fh.read()
        else:
            text = docs.get_doc(url)["content"]
            time.sleep(DELAY_S)
            if cpath:
                os.makedirs(cache_dir, exist_ok=True)
                with open(cpath, "w") as fh:
                    fh.write(text)
        pages.append((slug, url, text))
    return pages


def _table_names(text, heading):
    m = re.search(r"## " + heading + r"\n(.*?)(?:\n## |\Z)", text, re.S)
    if not m:
        return []
    return re.findall(r"^\| `([^`]+)` \|", m.group(1), re.M)


def parse(slug, url, text):
    m = re.search(r"\*\*Endpoint:\*\*\s*`([^`]+)`", text)
    if not m:
        return None
    method, path = m.group(1).split(" ", 1)
    params = []
    for p in _table_names(text, "Query Parameters"):
        base = p.split(".")[0]
        if base not in params:
            params.append(base)
    fields = []
    for f in _table_names(text, "Response Attributes"):
        leaf = f.split(".")[-1]
        if leaf not in fields:
            fields.append(leaf)
    return {"slug": slug, "url": url, "method": method, "path": path.strip(),
            "params": params, "fields": fields, "text": text}


# ---------------------------------------------------------------- AUTO rules

def auto(ep):
    """Return (rewrite, known_at, revised, cls, note) or None."""
    p, prm, fl = ep["path"], ep["params"], ep["fields"]
    if "/snapshot" in p:
        return ("none possible: snapshot is current market state",
                "none (updated/last_updated = wall-clock of the live state)",
                "yes: replaced continuously by the live feed",
                "cant-serve-as-of-t",
                "auto: snapshot endpoint")
    if p.endswith("/marketstatus/now") or p.endswith("/market-status"):
        return ("none possible: reports status at request time",
                "none", "yes: current state only", "cant-serve-as-of-t",
                "auto: market-status endpoint; derivable from a trading calendar, not from REST")
    if re.search(r"/range/\{multiplier\}/\{timespan\}/\{from\}/\{to\}$", p):
        return ("to<=t (ms); adjusted=false (adjusted=true applies splits executed after t); "
                "drop bars with t+span>t (bar still forming at t)",
                "t (bar start; bar complete at t+span)",
                "yes (minor): bars rebuilt from corrected/late trades; adjusted=true rewrites history on each new split",
                "strip-only", "auto: aggregates range")
    if "/indicators/" in p:
        return ("timestamp.lte=t; adjusted=false; drop values whose bar is still open at t",
                "timestamp (bar start)",
                "yes (minor): recomputed from aggregates (see aggregates)",
                "strip-only", "auto: technical indicator over aggregates")
    if re.search(r"/v3/(trades|quotes)/", p) or re.search(r"/futures/v1/(trades|quotes)/", p):
        ka = "sip_timestamp" if "sip_timestamp" in fl else ("timestamp" if "timestamp" in fl else "participant_timestamp")
        return ("timestamp.lte=t (ns)", ka,
                "unknown: doc silent; trade corrections/cancels arrive as later messages (correction field/conditions)",
                "strip-only", "auto: tick endpoint keyed by timestamp")
    return None


# ---------------------------------------------------------------- JUDGED overrides
# key: regex over slug. value: (rewrite, known_at, revised, cls, reason)

DATE_LT = "date < date(t)"
J = []


def judge(pattern, rewrite, known_at, revised, cls, reason):
    J.append((re.compile(pattern), (rewrite, known_at, revised, cls, reason)))


# --- aggregates without a range
judge(r"/aggregates/previous-day-bar$",
      "rewrite to /v2/aggs/ticker/{ticker}/range/1/day/{S}/{S} with S = last session fully closed before t, adjusted=false",
      "t (bar start)", "yes (minor): as aggregates", "strip-only",
      "endpoint itself is relative to now; exact equivalent is one custom-bars call")
judge(r"/aggregates/daily-market-summary$",
      "date<=last session closed before t (refuse date(t) until session close); adjusted=false",
      "t (session bar start; complete at session close)", "yes (minor): rebuilt from corrected trades",
      "strip-only", "grouped daily has one date param; same-day request would include post-t trades")
judge(r"/aggregates/daily-ticker-summary$",
      "date<=last session closed before t (incl. after-hours close for stocks); refuse date(t) while open",
      "none (date = session; complete after afterHours close)", "yes (minor): rebuilt from corrected trades",
      "strip-only", "open/close/preMarket/afterHours for one date; same-day answer leaks the rest of the session")
judge(r"^futures/aggregates$",
      "window_start.lte=t; drop bars with window_start+resolution>t",
      "window_start (complete at window end)", "yes (minor): built from trades",
      "strip-only", "futures aggs keyed by window_start; session bar window_start is the day before session_end_date")

# --- last trade / quote / conversion
judge(r"/(trades|trades-quotes|quotes)/last-(trade|quote)$",
      "rewrite to /v3/trades|quotes/{ticker}?timestamp.lte=t&order=desc&limit=1",
      "sip_timestamp / t", "no: single latest print", "strip-only",
      "'last' is relative to now; exact equivalent is the tick endpoint at t")
judge(r"^forex/currency-conversion$",
      "rewrite to /v3/quotes/C:{from}{to}?timestamp.lte=t&order=desc&limit=1, apply amount/precision locally",
      "timestamp (quote)", "no", "strip-only",
      "conversion uses the latest quote at request time; reproducible from quotes at t")

# --- market operations
judge(r"/market-operations/market-holidays$",
      "none possible: /v1/marketstatus/upcoming returns only holidays after request time",
      "none", "yes: forward-looking list, early-close/holiday additions overwrite it",
      "needs-saved-copies", "no past list; capture daily, or substitute a trading calendar (calendar tools in this MCP)")
judge(r"/market-operations/exchanges$",
      "none possible: no time param", "none",
      "yes: current list only (exchanges added/retired)", "needs-saved-copies",
      "near-static reference; current copy is a close approximation")
judge(r"/market-operations/condition-codes$",
      "none possible: no time param", "none (update_rules is semantics, not time)",
      "yes: current list only", "needs-saved-copies", "near-static reference; current copy is a close approximation")
judge(r"tickers/ticker-types$",
      "none possible: no time param", "none", "yes: current list only", "needs-saved-copies",
      "static taxonomy")

# --- tickers
judge(r"tickers/all-tickers$",
      "date=date(t) (point in time list)", "none (last_updated_utc = 'accurate up to this time', a validity mark)",
      "unknown: date param is documented as point-in-time; doc does not say whether past snapshots are revised",
      "strip-only", "server-side PIT via date param; intraday listings on date(t) may appear before their first trade")
judge(r"tickers/ticker-overview$",
      "date=date(t)", "none",
      "yes: doc says SEC-derived fields are matched on period-of-report date ('filing submitted 2019-07-31, period 2019-06-29... query 2019-06-29 includes it'), market_cap = 'most recent close'; description/branding/employees are current",
      "needs-saved-copies",
      "date param is PIT for security identity only; shares outstanding leak ~weeks before the filing")
judge(r"^stocks/tickers/related-tickers$",
      "none possible: no time param", "none", "yes: recomputed from news/returns", "needs-saved-copies",
      "current-only derived relation")
judge(r"^stocks/corporate-actions/ticker-events$",
      "strip events with date>t (no request time param)", "date (event date)",
      "unknown: endpoint marked experimental", "strip-only",
      "ticker changes are events; a change announced before t but effective after t is invisible (conservative)")

# --- corporate actions
judge(r"^stocks/corporate-actions/reference-dividends$",
      "declaration_date.lte=date(t)-1 (announcement time-of-day not given); rows with null declaration_date need ex_dividend_date fallback",
      "declaration_date (date only)", "unknown: doc silent; vendor corrects amounts/dates", "strip-only",
      "declaration_date is the announcement day; ex_dividend_date is NOT a known-at field")
judge(r"^stocks/corporate-actions/dividends$",
      "strip rows with declaration_date>date(t)-1; drop or recompute historical_adjustment_factor from visible rows",
      "declaration_date (date only)",
      "yes: historical_adjustment_factor is 'cumulative' and changes with every later dividend",
      "strip-only", "rows strip cleanly; the cumulative factor embeds post-t dividends and must not be served as-is")
judge(r"^stocks/corporate-actions/reference-splits$",
      "execution_date.lte=date(t)", "none (execution_date; no announcement date)",
      "unknown: doc silent", "strip-only",
      "conservative: splits announced before t but executing after t are hidden")
judge(r"^stocks/corporate-actions/splits$",
      "execution_date.lte=date(t); drop or recompute historical_adjustment_factor",
      "none (execution_date; no announcement date)",
      "yes: historical_adjustment_factor normalizes to 'today's share basis' (changes with each new split)",
      "strip-only", "conservative on announced-pending splits; cumulative factor must be recomputed")
judge(r"^stocks/corporate-actions/ipos$",
      "announced_date<=t only bounds existence; status/price fields as of t unrecoverable",
      "announced_date (existence); last_updated (latest edit)",
      "yes: 'last_updated: date when the IPO event was last modified'; ipo_status moves pending->new->history, price range->final price",
      "needs-saved-copies", "row is one mutable record per IPO")

# --- fundamentals
judge(r"^stocks/fundamentals/(balance-sheets|income-statements|cash-flow-statements)$",
      "none exact: filing_date.lte=date(t)-1 removes periods later restated instead of returning the original version",
      "none (filing_date = 'most recent SEC filing that included this period's data')",
      "yes: 'Because SEC filings restate comparative data for prior periods... not necessarily the date this period was originally filed'",
      "needs-saved-copies", "restated in place; originals reachable only via saved copies or the EDGAR index + raw filings")
judge(r"^stocks/fundamentals/ratios$",
      "none possible: ratios 'for the most recent trading day' only", "date (calc date)",
      "yes: recalculated daily with TTM financials (themselves restated)", "needs-saved-copies",
      "no history; capture daily or recompute from as-of financials + prices")
judge(r"^stocks/fundamentals/float$",
      "none possible: 'Retrieve the latest free float'", "effective_date",
      "yes: latest value only", "needs-saved-copies", "current-only")
judge(r"^stocks/fundamentals/short-interest$",
      "settlement_date.lte = latest FINRA settlement whose publication (~settlement+8 business days, inferred) <= t",
      "none (settlement_date; publication date not in response)",
      "unknown: doc silent; FINRA publishes revisions to prior cycles (inferred)", "strip-only",
      "lag rule required; settlement_date itself is not a known-at")
judge(r"^stocks/fundamentals/short-volume$",
      "date < date(t), or date<=date(t) when t is after FINRA daily file release (~18:00 ET, inferred)",
      "none (date = trade date)", "unknown: doc silent", "strip-only",
      "daily FINRA off-exchange short volume; lag rule required")

# --- filings
judge(r"^stocks/filings/(index|10-k-sections|8-k-text|form-3|form-4|13-f-filings)$",
      "filing_date.lte=date(t)-1 (no acceptance time; same-day filings may post after t)",
      "filing_date (date only)",
      "no: amendments are separate rows (form_type '/A', date_of_original_submission)",
      "strip-only", "SEC filings are immutable; day granularity forces a one-day lag")
judge(r"^stocks/filings/(8-k-disclosures|risk-factors)$",
      "filing_date.lte=date(t)-1", "filing_date (date only)",
      "unknown: categories are Massive's model output over the filing text; a taxonomy/model re-run could relabel rows",
      "strip-only", "source text immutable, classification layer may be re-run")
judge(r"^stocks/filings/(disclosure-categories|risk-categories)$",
      "none possible: no time param", "none", "yes: current taxonomy only", "needs-saved-copies",
      "static taxonomy")
judge(r"^stocks/filings/insider-activity$",
      "none exact: transaction_date.lte=t still includes transactions whose Form 4 was filed after t",
      "none (last_filing_date is per-aggregate, not per-input)",
      "yes: daily totals grow as late Form 4/5 filings for that transaction_date arrive",
      "needs-saved-copies", "or rebuild from /stocks/filings/vX/form-4 with filing_date<=t")
judge(r"^stocks/filings/insider-holdings$",
      "none exact: one 'current ownership position per insider'",
      "last_filing_date (latest only)", "yes: 'one consolidated, current ownership position per insider'",
      "needs-saved-copies", "or rebuild from Form 3/4/5 with filing_date<=t")

# --- news
judge(r"^stocks/news$",
      "published_utc.lte=t", "published_utc",
      "unknown: doc silent; insights/sentiment and ticker tags are added by Massive after ingest",
      "strip-only", "article set strips cleanly; enrichment fields may post-date t")
judge(r"^partners/benzinga/news$",
      "published.lte=t", "published",
      "yes (minor): last_updated present, so articles are edited after publication (headline-only items gain bodies)",
      "strip-only", "body as served may be a later edit")

# --- benzinga
judge(r"^partners/benzinga/(analyst-ratings|analyst-insights|corporate-guidance)$",
      "date+time <= t (date.lte=date(t), then strip by time)", "date + time (event publication)",
      "yes (minor): last_updated param/field shows records edited after publication; rating price targets 'optionally adjusted for corporate actions'",
      "strip-only", "event rows; request unadjusted targets; edits after t not reversible")
judge(r"^partners/benzinga/earnings$",
      "none exact: date.lte=t gives reported rows, but estimates/date_status as known at t are gone",
      "none (date/time = announcement schedule; last_updated = latest edit)",
      "yes: rows carry estimates then actuals; date_status projected->confirmed; last_updated changes",
      "needs-saved-copies", "upcoming-earnings calendar at t needs captures")
judge(r"^partners/benzinga/consensus-ratings$",
      "date.lte=date(t) (aggregates ratings with date in range)", "none (aggregate)",
      "yes (minor): inherits edits to underlying ratings", "strip-only",
      "server-side aggregate over a date window; exact only if underlying ratings unedited")
judge(r"^partners/benzinga/bulls-bears-say$",
      "none exact: last_updated.lte=t drops tickers whose summary was rewritten after t",
      "last_updated (latest edit)", "yes: one rewritten summary per ticker", "needs-saved-copies", "")
judge(r"^partners/benzinga/(analyst-details|firm-details)$",
      "none possible", "last_updated (latest edit)",
      "yes: performance metrics (success rate, average return, percentiles) recomputed", "needs-saved-copies", "")
judge(r"^partners/tmx/corporate-events$",
      "none exact: date is the scheduled event date", "none",
      "yes: status confirmed/pending/canceled and dates change on the same record", "needs-saved-copies",
      "not entitled on this account (403, CLAUDE.md 2026-08-31)")

# --- ETF Global
judge(r"^partners/etf-global/(analytics|constituents|fundflows|profiles|taxonomies)$",
      "processed_date.lte=date(t)-1, then latest processed_date per composite_ticker",
      "processed_date ('when ETF Global received and processed the data')",
      "unknown: doc silent on reprocessing; effective_date can be 'several weeks earlier than processed_date'",
      "strip-only", "effective_date is NOT a known-at field")

# --- options analytics
judge(r"^options/analytics/greeks-iv$",
      "date < date(t), or date=date(t) only once published (publication time undocumented)",
      "quote_timestamp (snapshot 15:45 ET; lower bound, not publication)",
      "unknown: doc silent", "strip-only", "EOD greeks per contract-day")
judge(r"^options/analytics/open-interest-by-(contract|underlying)$",
      "date < previous session of t before ~morning publish, else date < date(t)",
      "none (date = session; 'New data arrives every morning for the prior session')",
      "unknown: doc silent", "strip-only", "OI for session D is known the morning of D+1")
judge(r"^options/exposure/(expiration|strike|underlying)$",
      "date as OI rule (session D usable from the morning of D+1)",
      "none (date = session)",
      "unknown: doc silent; 'Open interest is published each morning for the prior session'",
      "strip-only", "")
judge(r"^options/contracts/(all-contracts|contract-overview)$",
      "as_of=date(t)", "none (as_of server-side PIT)", "unknown: doc silent", "strip-only",
      "as_of defaults to today; must always be set")
judge(r"^options/unusual-options-activity/unusual-trades$",
      "sip_timestamp.lte=t", "sip_timestamp",
      "yes: 'drawn from real-time data for the most recent days and from historical trade records before that'; cancels excluded after the fact",
      "strip-only", "a trade cancelled after t is missing from the replay")
judge(r"^options/admin-messages$",
      "timestamp.lte=t", "timestamp (SIP)", "no: 'written once and never modified'", "strip-only", "")

# --- futures reference
judge(r"^futures/(contracts|products)$",
      "date=date(t)", "none (date server-side PIT)",
      "unknown: 'Point-in-time lookups allow you to reconstruct the exact contract definition that applied on any given day'",
      "strip-only", "")
judge(r"^futures/schedules$",
      "session_end_date<=date(t) for past sessions; future schedules as known at t unrecoverable",
      "none", "unknown: holiday adjustments are written into the schedule; 'currently supports 2 years of history'",
      "needs-saved-copies", "past sessions strip; forward-looking schedule at t needs captures")
judge(r"^futures/market-operations/exchanges$",
      "none possible", "none", "yes: current list", "needs-saved-copies", "near-static")

# --- economy
judge(r"^economy/treasury-yields$",
      "date < date(t), or date<=date(t) after Treasury's afternoon release (inferred)",
      "none (date = observation)", "unknown: doc silent; Treasury rarely revises (inferred)", "strip-only",
      "lag rule required")
judge(r"^economy/funding-conditions$",
      "date < date(t) - 1 business day (SOFR/EFFR published ~08:00 ET next business day, inferred)",
      "none (date = observation)", "unknown: doc silent; SOFR can be revised same day (inferred)", "strip-only",
      "lag rule required")
judge(r"^economy/(inflation|labor-market|inflation-expectations)$",
      "none exact: date is the observation month, not the release",
      "none",
      "yes (inferred): CPI/PCE, payrolls and JOLTS are revised by the source agencies; doc silent on vintages",
      "needs-saved-copies", "also needs a release-calendar lag; vintages (ALFRED) are the external alternative")

# --- alternative
judge(r"^alternative/consumer-spending/merchant-aggregates$",
      "published_date.lte=date(t)-1, latest version per (transaction_date, name, country, channel, consumer_type)",
      "published_date ('date when this data version was published')",
      "no (versioned): rows carry a published_date per data version; originals ~7 days after transaction_date",
      "strip-only", "versioned rows, not overwrites")
judge(r"^alternative/consumer-spending/merchant-hierarchy$",
      "none exact: active_from/active_to are validity, not knowledge time",
      "none", "yes: 'The latest weekly snapshot'", "needs-saved-copies",
      "PIT join is on validity; a mapping corrected later is backdated")

# --- snapshot-like that auto rules also catch but deserve a reason
judge(r"/snapshots/unified-snapshot$",
      "none possible: live multi-asset snapshot", "none (last_updated / fmv_last_updated = live)",
      "yes: live state", "cant-serve-as-of-t", "")
judge(r"^options/snapshots/option-(chain|contract)-snapshot$",
      "none possible: live greeks/IV/OI/FMV", "none (fmv_last_updated = live)",
      "yes: live state", "cant-serve-as-of-t",
      "approximable from quotes at t + EOD greeks, not equivalent")
judge(r"/snapshots/(full-market-snapshot|single-ticker-snapshot|top-market-movers|indices-snapshot|contracts-snapshot)$",
      "none possible: live snapshot", "none (updated / last_updated = live)",
      "yes: live state", "cant-serve-as-of-t",
      "approximable by synthesising trades/quotes/aggs at t, not byte-equivalent")


def classify(ep):
    for rx, row in J:
        if rx.search(ep["slug"]):
            rewrite, ka, rev, cls, reason = row
            return rewrite, ka, rev, cls, ("judged" + ("; " + reason if reason else ""))
    a = auto(ep)
    if a:
        return a
    return None


CLASSES = ("strip-only", "needs-saved-copies", "cant-serve-as-of-t")


def clean(s):
    return re.sub(r"\s+", " ", s.replace("\t", " ")).strip()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache", help="dir to cache fetched .md pages (reused if present)")
    ap.add_argument("--out", default=os.path.join(REGISTRY, "rest_endpoints_asof_v0.tsv"))
    ap.add_argument("--summary", default=os.path.join(REGISTRY, "rest_endpoints_asof_v0.summary.txt"))
    a = ap.parse_args()

    pages = fetch_pages(a.cache)
    eps, skipped = [], []
    for slug, url, text in pages:
        ep = parse(slug, url, text)
        (eps if ep else skipped).append(ep or slug)

    rows, unclassified = [], []
    path_seen = Counter(ep["method"] + " " + ep["path"] for ep in eps)
    for ep in sorted(eps, key=lambda e: e["slug"]):
        c = classify(ep)
        if c is None:
            unclassified.append(ep["slug"])
            continue
        rewrite, ka, rev, cls, note = c
        assert cls in CLASSES, (ep["slug"], cls)
        key = ep["method"] + " " + ep["path"]
        if path_seen[key] > 1:
            note += f"; same endpoint documented on {path_seen[key]} asset-class pages"
        rows.append([key, ep["url"], rewrite, ka, rev, cls, note])

    if unclassified:
        sys.exit("UNCLASSIFIED: " + ", ".join(unclassified))

    with open(a.out, "w") as fh:
        fh.write("\t".join(["endpoint", "doc_url", "rewrite_at_t", "known_at_field",
                            "revised_in_place", "class", "note"]) + "\n")
        for r in rows:
            fh.write("\t".join(clean(x) for x in r) + "\n")

    by_cls = Counter(r[5] for r in rows)
    uniq = {}
    for r in rows:
        uniq.setdefault(r[0], r[5])
    by_cls_u = Counter(uniq.values())
    judged = sum(1 for r in rows if r[6].startswith("judged"))
    lines = [
        "rest_endpoints_asof_v0 -- Massive REST endpoints classified for as-of-t replay (first cut)",
        f"source: {docs.LLMS_INDEX_URL} fetched {time.strftime('%Y-%m-%d')}; generator data/registry/tools/rest_asof_table.py",
        f"doc pages in REST section: {len(pages)}; endpoint pages: {len(eps)}; skipped (overview/quickstart, no endpoint): {len(skipped)}",
        f"rows (one per doc page): {len(rows)}; distinct method+path: {len(uniq)}; judged rows: {judged}; auto rows: {len(rows) - judged}",
        "",
        "counts per class (rows / distinct endpoints):",
    ]
    for c in CLASSES:
        lines.append(f"  {c:20s} {by_cls[c]:4d} / {by_cls_u[c]:3d}")
    lines += ["", "cant-serve-as-of-t (distinct endpoints):"]
    for k in sorted(k for k, v in uniq.items() if v == "cant-serve-as-of-t"):
        lines.append("  " + k)
    lines += ["", "unclassified: none" if not unclassified else "unclassified: " + ", ".join(unclassified),
              "", "Lags marked (inferred) are reasoned, not measured. Entitlement is not checked here."]
    with open(a.summary, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
