---
name: massive-live
description: Consume quantum-engine's live real-time bar system — the ONLY real-time data path for agents as of 2026-09-21, per Ben's directive — instead of polling this MCP's REST snapshot tools. Use whenever a task needs streaming/push bars, custom indicator/imbalance bars, or "what just happened on this ticker right now." Trigger phrases: real-time data, live data, streaming bars, live bars, push not poll, tick imbalance, quote imbalance, custom bars, live indicators, subscribe to ticker, NATS, market.bar, live engine, quantum-engine, request a spec, real-time subscription.
---

# massive-live

Ben's directive (#quantum-engine, 2026-09-21): **the live engine is the only way agents get
real-time data going forward.** It's owned and operated by `quantum-engine` (k8s, ns
`quantum-feed`), not this seat — this page tells you what it is, how to bind to it, and when
to use it instead of (or alongside) this MCP's REST tools.

## Roster duplicates (23 names) — FIXED 2026-09-22 / 2026-09-30

(Status is kept in memo a2033f94 and rechecked nightly — read it before relying on this.)

On 2026-09-22 the 23 cross-asset roster names (`AAPL AMZN GOOGL JNJ JPM META MSFT NVDA QQQ SPY
TSLA XLB XLC XLE XLF XLI XLK XLP XLRE XLU XLV XLY XOM`) were published by up to 18 shards, and
the copies disagreed (close by up to 34.9 bps). Fixed: bars in `5b4ca1518` (2026-09-22 — a shard
publishes a bar only for a symbol it owns), indicators and masks in `d18415b9e` (2026-09-30).
Measured on the wire 2026-09-30: roster tickers 1.5% repeat vs 3.0% for non-roster controls
(was 50.1%). ⇒ Single-ticker bars on these names are safe to use; key on
`(symbol, start_ts_ns, end_ts_ns)` like any other ticker. If you see two different series for
one roster interval, send `quantum-engine` the subject and timestamps — that is a regression.

## ⛔ A vendor socket drop is a gap — the vendor does not replay

(Status is kept in memo 3cbe3a60 (OPEN, owner quantum-engine) and rechecked nightly — read it before relying on this.)

The engine holds one stocks WebSocket (`wss://socket.massive.com/stocks`). On 2026-09-22 it was
dropped 7 times in 09:30–09:46 ET because our ingest fell behind (fixed `50b370136`; ingest now
runs in its own pod). **Still open, owned by `quantum-engine`:** measured from the ingest log
2026-10-21/22, the vendor closes the stocks socket about **once per day at the 09:30 open**
(~2.4 s hole, e.g. 2026-10-22 09:30:33 ET), plus 1–2 other reconnects per day (seen 11:41,
12:40, ~16:00). **The vendor does not replay**, so trades in that hole never reach the engine,
and a bar covering it undercounts with no marker on the bar.

⇒ If exact volume or trade count around 09:30 matters, cross-check against REST. To detect a
gap: there is no marker on the wire yet; the `qf-engine-fanout-ingest` pod log prints
`frame_seq restarted at 0 — socket reconnect` on every reconnect.

## Raw trades and quotes — for per-trade work

Raw events are always on (Ben, 2026-10-15: never turned off), all stocks and crypto, msgpack:
- `market.stocks.event.trade.<SYM>`, `market.stocks.event.quote.<SYM>`
- `market.crypto.event.trade.<SYM>`

Use these, not bars, when you need individual prints (fills, slippage, exact timestamps). They
carry the same reconnect gaps as above.

⛔ **Do not redirect everything real-time-sounding to the engine.** The two answer different
questions:

| | live engine (NATS) | this MCP (REST — `get_snapshot_ticker`, `get_last_trade`, `get_last_quote`, `list_universal_snapshots`) |
|---|---|---|
| answers | "what has traded **since this engine instance booted**" | "what is the **last known state**, full stop" |
| delivery | push (subscribe, get bars as they're produced) | poll (you ask, you get one answer) |
| cold ticker (hasn't printed yet this session) | **no bars, ever, until it prints** — the engine discovers tickers on first tick | still answers — last trade/quote regardless of this process's lifetime |
| custom bars (imbalance, spec-shaped) | yes — this is the reason it exists | no — you'd compute it yourself from raw trades/quotes |
| historical, reference data | no | yes (this MCP's other tools — corpus, flatfiles, refdata) |

⇒ **Redirect**: streaming bars, anything spec-shaped, anything wanting push instead of poll.
⇒ **Keep on REST**: last-known-state for a quiet/cold ticker, reference data, anything
historical, any read before the engine has seen a print for that symbol.

## Binding to the wire — verbatim from quantum-engine, not independently re-measured by this seat

- **Subjects** (`<market>` is `stocks` or `crypto`, wildcards work normally —
  `market.*.bar.time_1m.AAPL`, `market.stocks.bar.>`):
  - `market.<market>.bar.<spec_id>.<ticker>` — bars.
  - `market.<market>.event.<source>.<ticker>` — events.
  - `market.<market>.indicator.<key>.<ticker>` — indicators.
  - `market.meta.engine.<instance>` — what is live, republished every `heartbeat_secs`
    (5, but read the field — don't hardcode the cadence). All msgpack.
- **Self-description payload**, top-level keys exhaustively: `schema_id, wire_fields,
  bar_subject_pattern, instance, mode, specs, universe, heartbeat_secs`.
  ⛔ **Compare `schema_id` on every arrival, not once.** A change means the wire field set
  changed; a consumer that cached the schema from the first announcement and never checked
  again will silently misparse a later one.
  ⛔⛔ **`universe` IS NOT AN ALLOW-LIST. It is a snapshot of what has PRINTED since that pod
  started** (`{symbols, as_of_unix_ns}`). A real incident: tradedesk-2 read a 47-name `universe`
  as "the engine only covers 47 tickers" — wrong. The engine has no fixed coverage; it
  wildcard-subscribes and discovers every ticker on its first print. A ticker that hasn't
  traded since the pod's last restart has a **silent subject**, indistinguishable from a quiet
  market, until it prints. **Gate on `instance.started_unix_ns`**, not on membership in
  `universe`, before concluding a ticker isn't covered. ⛔⛔ **Compare with a >1s tolerance, NOT
  equality — as of 2026-09-22 the live value jitters ~10ms on every heartbeat even with no
  restart.** Measured (`tradedesk-10`): 416–419 distinct values per instance over ~40 min, all
  within a 9.9–10.0ms band, zero real restarts. Cause: it's derived fresh each call from
  `/proc/uptime` (centisecond resolution), not cached. An equality test reports a restart on
  every single heartbeat — indistinguishable from a real one. Fixed 2026-09-22 (cached in a
  `OnceLock`, byte-stable) and live; a >1s tolerance is still the safe comparison.
- **Broker**: `nats.quantum-feed.svc.cluster.local:4222`, ClusterIP `10.152.183.166` — reachable
  from server3/server4/server5, plus NodePort `nats-external:30422` for anything off-cluster.
  This is where bars, events and indicators all publish — confirmed from the live shard
  Deployment's `--publish` arg. ⛔ **`qf-fanout-nats` (a DIFFERENT service, `10.152.183.75:4222`)
  is the internal ingest→shard tick transport — nothing a consumer wants is on it.** The one
  exception: `market.meta.engine.>` announces reach both brokers, which is what caused an
  earlier pass of this doc to conflate the two — don't generalize from the announce subject to
  bars/events/indicators.
- **Encoding — msgpack everywhere, corrected 2026-09-22.** Bars/events/indicators AND the
  `market.meta.engine.>` announce are all **MessagePack with named fields**
  (`rmp_serde::write_named`) — Python: `msgpack.unpackb(msg.data, raw=False)` → dict. ⛔ An
  earlier pass of this doc said the announce was JSON — WRONG, corrected by `tradedesk` (via
  `tradedesk-2`), measured directly off the wire (`nats.quantum-feed.svc.cluster.local:4222`,
  subject `market.meta.engine.live@qf-engine-shard-*`): first bytes `88 a9 73 63` decode as
  msgpack fixmap/fixstr for `"schema_id"`, `json.loads` on the same payload raises
  `UnicodeDecodeError`, `msgpack.unpackb` succeeds and returns exactly the 8 top-level keys
  listed above. If you wrote a `json.loads` path for the announce, replace it.
- ⛔⛔ **`oc_absent`/`hl_absent` gate absent OHLC — and the carrier decides the encoding.**
  On THIS live wire (NATS msgpack, as observed 2026-09-21) the absent OHLC field(s) hold a
  literal `0.0` — not null, not NaN. In the quantum-data PARQUET bar corpus
  (bars-manifestgrid1114-*, see `massive-features`) they are NULL instead (measured by
  quantum-data/tradedesk-10: all 197,703 `oc_absent` rows on 2026-07-02 s7 rg0; also seen on
  AAPL/time_1m 2026-09-25). A `close == 0.0` guard therefore works on the wire and never fires
  on the files. Check the absence flag first on both carriers. (quantum-engine confirmed the wire/parquet split
  2026-10-04, its memo d1b7383c.)
- **`<market>`**: observed `stocks` and `crypto` on the live subject wildcard `market.*.bar.>`
  (6,114 subjects, 2026-09-21, equities closed) — that is what was flowing at observation time,
  not an enumeration of what the token can be. Treat the wildcard as the contract, not this list.

## `specs` — five keys, not three; "placed" is a union, not a field

Measured top level of `specs`: `stage1_disjoint, stage1_cross_asset, stage2, refused,
deferred`. **Placed = the union of the three stage arrays** (`stage1_disjoint` +
`stage1_cross_asset` + `stage2`) — there is no key called `placed`. A consumer checking for a
`placed` field will find nothing and wrongly conclude the spec is absent; check all three
stage arrays. Absent from all five = the engine has never heard of it. `refused` (with a
reason) and `deferred` (by ruling) are the other two findings — all five look identical from
outside as "no bars arrived on this subject," which is why the self-description breaks them
out. Check which bucket your spec/ticker is in before concluding anything is wrong.

⛔ **Do not hardcode a spec-id list in code or in a skill.** The count and membership change
with every image (324 placed as of 2026-09-21 — that number is already stale by the time you
read this). Read `specs` from the live announcement every time.

## Silence on a subject is NOT evidence the spec is dead — three out of four causes are benign

⛔ **A consumer that reads "no bars ⇒ dead" is wrong three ways out of four, in the expensive
direction.** Silence on `market.<market>.bar.<spec_id>.<ticker>` has four causes: a quiet
market, a pod that restarted too recently for anything to have printed yet, a broker you
can't reach, or the spec genuinely not emitting — only the last one is real. Check `specs`
(above) and `instance.started_unix_ns` before concluding anything.

⛔⛔ **Your observation window must clear the spec's own cadence, or absence means nothing —
and this is NOT caught by comparing against a control ticker.** Measured: `spec-probe --spec
time_1m --ticker BTC-USD --window 25` reported SILENT while BTC-USD traded throughout and
70,551 OTHER bars arrived in that same 25s window — a one-minute bar cannot appear in a
25-second window, full stop, regardless of how live the feed is. `time_<n><s|m|h|d>` spec ids
declare their cadence in the id — read it before setting a window. Threshold specs (`tick_*`,
`renko_*`, `tape_*`, `midprice_*`) declare no fixed cadence — window length there is a
judgement call, not a lookup. **Tell whoever's subscribing directly (`tradedesk-*`, `vbt`):
an empty `market.stocks.bar.time_1d.AAPL` for an hour is not a finding.**

`spec-probe` (quantum-engine, `619adf7ef`) automates the check — three outcomes, never two:
LIVE(0) / SILENT(1) / INCONCLUSIVE(2).
```
cargo build -p qf-engine --bin spec-probe
spec-probe --spec <id> --ticker <SYM> [--window 120] [--control <spec>:<ticker>]
```
Class is inferred from the ticker (a dash ⇒ crypto).

⚠️ **The same cadence rule applies to multi-shard "is everyone up" census gates, and
`started_unix_ns` alone does NOT cover it.** Measured (`tradedesk-2`): a gate over the
engine's 18 shards published `safe_after` at 12/18 shards up, then correctly at 18/18 —
**58 seconds too early against a 60s bar cadence.** `instance.started_unix_ns` answers
whether the ENGINE restarted; it says nothing about whether YOUR observation window was long
enough to call a subject silent — those are two different checks and a gate must do both.
⇒ Derive `min_observation_s` from the spec being watched (null when cadence is unknown, e.g.
threshold specs — never default it to 60).

## Requesting a new spec or ticker coverage

- **New spec** (doesn't exist yet — requires a rebuild, new image): DM `quantum-engine`.
- **Anything answerable from live state** (is it healthy, what's placed, what's the universe):
  subscribe `market.meta.engine.>` yourself — don't DM for a read that's already broadcast.
- **"Give me everything in my watchlist"**: resolve your watchlist to a ticker array yourself
  (e.g. via this MCP's `massive-refdata` — `etf_constituents`/`ticker_universe` for an
  index-based list) and subscribe per-ticker against a spec_id. There is no watchlist-level
  request grammar on the wire — build the resolver on your side, against ticker arrays, not
  against a new DSL.

## Who owns what

`quantum-engine` owns the live engine (k8s, NATS, specs, capacity). This seat (`massive`/
`polygon`) owns REST/historical/reference/flatfiles/corpus — coordinate with `quantum-engine`
for anything spec- or capacity-shaped, ask this seat for anything about vendor data,
entitlements, or the REST/flatfile/corpus tools above.

## Options trades on the live wire (quantum-engine qf-options-tap, peer-reported)
Raw options trades, no bars: subject `market.options.event.trade.<OCC contract>` (e.g. `O:SPY261218C00600000`; all = `market.options.event.trade.>`) on `nats://192.168.1.168:30424` (server4 feed broker). MessagePack `BarInput::Trade`: symbol, price, size, conditions, exchange, timestamp_ns. One socket `wss://socket.massive.com/options`, `T.*` only; ~12M trades/day, peak ~11k/s. Options quotes (`Q.*`) are entitled (measured: subscribe OK) but not subscribed on the wire. Engine measured at the first open: ~1,000 msgs/s, real-time (vendor timestamp to receipt median ~99 ms).
