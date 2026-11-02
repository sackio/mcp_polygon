---
name: massive-realtime-rest
description: Get near-real-time US equity prices via REST polling through the massive/polygon MCP — the lightweight alternative to the full NATS live engine (see massive-live) for a trading pod that needs current prices for rule evaluation (stops, closes, targets) rather than tick-level streaming. Use whenever an agent needs "current price" or "live snapshot" for a moderate symbol set without building a NATS subscriber. Trigger phrases: real-time REST, live price polling, current price, live snapshot, batch quote, paper trading data, no API key in pod, snapshot all tickers.
---

# massive-realtime-rest

For anything wanting streaming/push or custom spec bars, see `massive-live` instead — this
skill is REST polling, a simpler and sufficient path for periodic rule evaluation (an
end-of-day or intraday cron checking a stop/target/SMA-cross) rather than tick-by-tick.

## Entitlement — confirmed real-time, not delayed

Verified live 2026-09-23 (mid-session, AAPL): a trade returned by `get_last_trade` was 4 seconds
old at receipt — real-time, not the 15-minute-delayed data some non-professional plans carry.
`get_last_trade`, `get_last_quote`, `get_snapshot_ticker`, `get_snapshot_all` are all confirmed
live REST tools on this account; there is no push/websocket delivery from Massive itself
(that's what `massive-live`'s NATS engine now provides fleet-wide instead).

## Batch, don't loop per-symbol

`get_snapshot_all(market_type="stocks", tickers=[...])` takes a ticker list and returns ALL of
them in ONE call — for a ~200-symbol scan this is one request, not 200. No verified hard rate
limit number for this account, but it's moot once you're batching this way rather than issuing
one call per symbol.

## No new credential needed in a k8s pod

This MCP (`http://server4:24400/mcp/v1`) holds the Massive API key server-side — a consumer
pod needs only network reachability to that address, the same access any batch job already
has. **This is not a change requiring operator authorization** — no key gets mounted in the
consuming pod either way.

## When this isn't enough

- A rule needs push/streaming rather than poll-on-a-schedule → `massive-live`.
- A rule needs a custom computed bar (imbalance, renko, a spec) rather than raw last-trade/
  quote → `massive-live` or `massive-replay` for the historical/backtest side of the same spec.
- A cold/quiet ticker's last-known state matters even when nothing printed recently → this
  path still answers (unlike the live engine, which has no bars until a ticker prints), that's
  the actual reason to prefer REST here.
