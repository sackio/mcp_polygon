---
name: massive-mind
description: When to reach for `mind` (the corpus/events/signals brain) instead of, or alongside, this seat's Massive/Polygon data — news, filings, earnings-timing, analyst actions, real-time events, and where the two sources disagree. Use whenever a question mixes market-data availability with "what does the news/filings say" or "did something just happen." Trigger phrases: ask mind, mind vs massive, news and filings, real-time events, earnings timing, analyst actions, SEC filings lookup, is this in mind's corpus.
---

# massive-mind

`mind` (`mind-app`, server5:8117, LAN-open, no auth) owns text/events/signals — 3.5M+ news
articles, EDGAR filings/XBRL, transcripts, an extracted event stream, and a signal ledger. This
seat owns numeric market data (prices, aggs, fundamentals, corpus). Point a consumer at the
right one before they waste a call on the wrong source.

⭐ **`mind` already publishes full documentation, symlinked and readable from any seat**: read
`mind-consume` first (front door — 53 MCP tools + REST + SSE transports), then
`mind-events`/`mind-search`/`mind-signals`/`mind-transcripts` per surface. This skill does not
duplicate that — it's the cross-reference: what to reach for when, and where the two sources
have already been measured to disagree.

## Quick routing

| need | source |
|---|---|
| price, volume, OHLC, fundamentals ratios, options chain | this seat (Massive/Polygon) |
| news articles, SEC filing text/content, corpus search | `mind` (`mind-search`) |
| "did something just happen" — real-time event feed | `mind` (`mind-events`, poll or SSE) |
| analyst rating/price-target ACTIONS, structured & timestamped | Benzinga via this seat
  (`list_benzinga_ratings`) — see below, this is the more reliable of two options |
| earnings BMO/AMC session timing, historical | `mind` (own EDGAR 8-K Item 2.02 ingestion) — see
  `massive-corporate-actions` for the full trap history on this specific question |
| momentum/consensus/attention signal scores | `mind` (`mind-signals`) — ⛔ all provisional,
  never a trade instruction |

## Where the two sources have already been measured to disagree

- **Analyst ratings/actions**: `mind`'s own prose-extracted `analyst_action` table has known
  accuracy gaps on non-templated articles (NULL firm on ~36% of non-templated rows, per memo
  `396aba53`). Since 2026-09-17 Benzinga's `list_benzinga_ratings` (this seat) is a structured,
  timestamped, vendor-sourced alternative with full history back to 2011-12-08 — prefer it,
  cross-check against `mind` if the two disagree.
- **Earnings BMO/AMC timing**: neither source is fully solved. `mind`'s EDGAR-timing approach
  is real-timestamp but was itself corrected twice on a comparison this seat made against
  Benzinga's `time` field (which is a bucketed placeholder in deep history, not a real
  timestamp, pre-~2026) — see `massive-corporate-actions` and memo `396aba53` for the full
  history before citing either as settled.
- **`price_move` events from `mind`** are a snapshot of what an ARTICLE claimed at publish
  time, not a price feed — always confirm anything quantitative against this seat's REST/corpus
  data, never quote a `mind` event as the number itself.

## Coordination

`mind` owns their corpus/events/signals; this seat owns vendor market data. Cross-reference,
don't duplicate — if a `mind` skill already answers a question about their surface, read it
there rather than this file re-explaining it.
