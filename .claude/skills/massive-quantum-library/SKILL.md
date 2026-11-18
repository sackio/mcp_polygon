---
name: massive-quantum-library
description: Compute bars, indicators, and signal masks yourself using quantum-library's qf_library/qf_bindings catalog — the same compute code quantum-engine runs live on the wire (see massive-live), but drivable directly from Python/Rust over your own bar data. Use whenever a task needs a specific indicator/signal/bar computation reproduced exactly (backtest-live parity), or wants to enumerate what's in the catalog. Trigger phrases: qf_library, qf_bindings, signal mask, indicator catalog, tape events, bar spec, beta pair, asof_fill, warmup NaN, exposed_names, run an indicator myself.
---

# massive-quantum-library

Owned by `quantum-library` (not this seat) — draft reviewed by them before publish, same
process as `massive-live`. Report anything that looks wrong to them, not to this seat, per
their own rule: send the surface key + input + output, not a conclusion.

`qf_library` is PURE COMPUTE, zero I/O — values in, values out, no clock/network/filesystem.
Quantum-engine's live wire (`massive-live`) runs this exact catalog on live data; this skill
is for driving the SAME catalog yourself, over data you supply (e.g. from `massive-corpus` or
`massive-flatfiles`).

## ⛔ Use the library — do not roll your own (Ben, verbatim)

- "zoo and tape need to use library!" (#tradedesk 2026-10-24 07:48)
- "basically anything using bars, indicators, signals tape events, library is our main source
  for this" (#tradedesk 2026-10-24 07:53)
- "you shouldn't be rolling your own trading logic you can use the stuff from quantum library
  which already has a trading surfaces" / "I think that library also runs the portfolio math"
  (#tradedesk-legacy 2026-10-22 20:13/20:14)
- "a lot of the replay logic performance metrics things like that I'll need to get set up in
  quantum library and potentially include GPU flavors too" (#tradedesk 2026-10-29 09:09)
- "faster more centralized code for searching, which can be built with persist to achieve
  blazing speed" / "keep in mind we want super fast, smart algorithms, gpus etc"
  (#tradedesk 2026-11-07 12:40/12:43)
- "creating replicable postmortems ... a useful reusable piece of code potentially that
  library could potentially own" (#tradedesk-tape 2026-10-21 13:28)

⇒ Bars, indicators, signals, tape events, the trade kernel and exits, sizing, cost models,
portfolio math and trade-performance metrics all come from `qf_library`. If what you need is
missing, **ask `quantum-library` to add it** (with GPU flavors where it is search-heavy)
rather than writing a local copy. A local reimplementation breaks backtest↔live parity
without anything signalling that it has.

## Getting it: Python bindings

```
cargo build -p qf-bindings --features python   # produces libqf_bindings.so
# put it on PYTHONPATH as qf_bindings.so
```
`qf_bindings.exposed_names()` / `.exposed_count` — **the live enumerator, never a hardcoded
count.** The catalog grows (measured 535 → 539 between two builds a few weeks apart) — always
call this against the commit you actually built and cite the count with the commit.

## The four things in the catalog

1. **EVENTS** — raw trades/quotes, plus TAPE events from `qf_library::tape::default_detectors()`:
   `sweep`, `absorption`, `iceberg`, `queue_depletion`, `block`, `flicker`. ⚠️ **`flicker` is
   diagnostic-only — never drive a mask off it alone.**
2. **BARS** — bar TYPES from `bars::default_registry()` (each entry has a `category`). The
   catalog of SPECS (bar type + params = the wire ids `massive-live` documents) is
   `candidate::manifest::default_manifest()`, built in waves — don't hardcode a spec-id list
   here either, same rule as `massive-live`. On-demand, not in the standing catalog:
   `beta_pair_specs`, `beta_role_template`/`place_beta_role` (per-ticker beta vs
   market/index/sector — an unmapped role is absent, not zero).
3. **INDICATORS** — namespaced `talib:` `pandas_ta:` `technical:` `wqa101:` `cdl:`
   `candlestick:` `monotonic:` `vbt:` `raw:` `badge:`. Real keys look like `cdl:2crows`, not
   `talib:RSI` — check `exposed_names()` before assuming a key exists.
4. **SIGNAL MASKS** — `signal:*` (matches `SignalKind::ALL`), fed an indicator's scalar series,
   emits a single bit.

## ⛔⛔ Two parameter shapes — every surface takes EXACTLY one, and probing with one miscounts the other

Indicator families take `Surface(name, {"ticker": "AAPL"})`. **Signal, postprocess and badge
families REJECT `ticker`** — literal error `unknown parameter 'ticker'`. Probing with only one
shape makes the other family look broken (measured: an early probe reported 122 unbuildable
surfaces when the real number, correcting for this, was 92).

## Calling it

`Surface(name, params)` → `.init_state()`, then `.step(state, input)` (streaming) or
`.span(state=..., inputs=[...])` (batch — both kwargs required), `.drain(state)`,
`.encode(state)`/`.decode(payload)` to save/load. Attributes (not methods): `.name .warmup
.input_kind .output_kind .state_version`.
Inputs: `Input.bar_slice({open_ts_ns,close_ts_ns,open,high,low,close,volume[,metric]})` — pass
NaN (or `None`) for an absent price; the surface skips that bar. `Input.bar`,
`Input.scalar(timestamp_ns=..., value=...)` (typed args, not a dict), `Input.event` (raw
trade/quote), `Input.panel_row`.
Output shape: a SCALAR output (most indicators) comes back from `.step`/`.span` as a plain
Python float / list of floats, bypassing JSON entirely — e.g. `talib:sma` step →
`[[nan], [nan], [11.3], …]`, NOT a dict. Only non-scalar outputs (masks: `bit`+`timestamp_ns`,
and other structured kinds) arrive as JSON-decoded dicts.
⭐ Since master `81b438d74`, the `Surface` class's own docstring states the exact output shape
per kind, that percentile-style thresholds are fractions (not 0-100), and peak/valley
semantics — read it directly (`help(Surface)` or the source) rather than this skill re-deriving
those specifics; it's the authoritative, always-current copy.

⛔ **Contract: streaming ≡ batch, byte-identical, no tolerance.** If the two paths disagree on
your data, that's a real defect worth reporting (with surface key + inputs + outputs), not
expected floating-point noise.

## ⛔⛔ Absence is where the real traps are

**Warmup convention is NaN, not zero, not absent.** **FIXED (F4, master `305095455`):
`.warmup` is now computed per-instance from the params you actually built with, and it must
never UNDERstate** — held by `tests/declared_warmup_is_observed.rs` at both the defaults and
with each window param raised to 3×. **It MAY still overstate**: `talib:sma` built with
`timeperiod=3` still declares `14` (the registry floor is kept as a safe minimum) even though
it emits real values from bar 3. ⇒ Waiting for `.warmup` before trusting output is now SAFE —
you may just lose a few real values at the very start. ⚠️ **Exception: `pandas_ta:hilo` has no
bounded warmup** — its NaN can persist past `.warmup` depending on the data; don't gate on
`.warmup` alone for that surface.

**FIXED (landed on master, commits `a679f64e7`/`ffa5e5017`): at an absent input bar, every
registry indicator now emits NaN, uniformly** — the earlier `talib:atr`-repeats-the-previous-
value defect is gone. State: every surface skips an absent bar cleanly, EXCEPT
windowed/multi-bar surfaces (mostly `cdl:*` patterns), whose output turns NaN for a few bars
AFTER a gap too — that NaN still means cannot-evaluate, never a wrong number.
`pandas_ta:brar`/`pandas_ta:coppock`, which used to produce shifted numbers around a gap, are
also fixed.

**FIXED (landed on master, `1c995c595`): a Mask output is now `{bit, timestamp_ns, evaluable}`.**
`evaluable` = input was finite AND the mask had warmed up. When `evaluable` is false, `bit` is
0 and means "no data" — never read a false `evaluable` row's `bit` as a real signal value.
⇒ Check `evaluable` on every mask row instead of the old `oc_absent`-plus-first-finite
workaround.
**FIXED (master, `af3fb8c30`): `CombinationSurface` now carries `evaluable` correctly** —
`CombinationLegInput` carries the flag per leg, and a combined row is `evaluable` only when
EVERY leg in it is. Trust the combined output's `evaluable` directly now; still Rust-only, no
Python binding.
**Landed (master, `e57feea86`): `qf_library::signal::generate_batch_signal_evaluable` /
`generate_batch_dual_evaluable`** return `(bits, evaluable)` for a whole column at once —
`evaluable` comes from stepping the streaming kernel, so it matches the per-row flag exactly.
⚠️ **Rust API only — no Python binding, no `exposed_names()` entry.** Don't look for it from
`qf_bindings`.

## Combining masks and crossing clocks

Same-clock boolean combination (`CombinationSurface`, boolean RPN over mask legs) exists in
the Rust crate but **has no Python binding** — same-grid masks are just equal-length arrays in
input order, so plain numpy boolean logic covers this in practice.

Cross-clock (aligning a slower spec's output onto a faster one): `asof_fill(source_values,
source_close_ts, target_open_ts, default)` — verified lookahead-free (a source bar closing at
t=300 is invisible to a target opening at t=150; inclusive at CLOSE==OPEN). Use this instead of
a hand-rolled `pandas.merge_asof`, which can silently admit lookahead. Raises on mismatched
lengths or a non-monotonic timestamp series on either side.

## Absent prices in `bar_slice`

Since `ddc09021e` (master, 2026-09-26), `Input.bar_slice` reads fields directly rather than
through JSON — pass NaN (or `None`) for an absent price to mean "no group here," and `None` on
the optional `metric` field for "no metric." This matters in practice: **17.8% of full-market
bars carry an absent OHLC group**, not a rare edge case.

## Who to ask what

Quantum-library decides: whether a surface's output is correct, what a surface computes/reads,
whether two code paths are the same computation. Quantum-library does NOT own: data
availability/coverage (ask this seat or quantum-data), the live wire/engine (ask quantum-engine,
see `massive-live`/`massive-replay`).
