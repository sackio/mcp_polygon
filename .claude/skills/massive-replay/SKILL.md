---
name: massive-replay
description: Run quantum-engine's spec-computation engine over SAVED historical files instead of the live feed — the same bar-generation code path as massive-live, for backtest-live parity. Use whenever a task needs historical bars for a specific spec computed by the actual engine (not hand-rolled from raw trades/quotes), needs to feed a custom ticker set or file combination through it, or needs cross-day state carried between replay runs. Trigger phrases: replay the engine, full-day-replay, backtest-live parity, run engine offline, historical spec bars, generate bars from saved files, state across days, multi-day replay, QF_BARS_OUT_DIR, batch-day-k8s. Also read before a tape replay through the replay publisher on the cluster (not_loaded refusals, loading or releasing tape holds, publisher memory, starting wide engines). NOT for replaying a trading book — that is paper-engine-replay.
---

# massive-replay

Counterpart to `massive-live` — that skill covers CONSUMING the running engine; this one covers
RUNNING it yourself over saved history. Owned by `quantum-engine`, not this seat. Ben's
directive (#massive, 2026-09-26): agents should be able to do this themselves, not go through
quantum-engine each time. All of the below ships in `full-day-replay` (re-verified 2026-10-26,
memo `b4e1d9e3`) — nothing needed building, the gap was access/documentation only.

⛔ **Not for book replays.** Replaying a trading book (a desk's strategy over history) runs in the
paper engine (Ben, 2026-11-14) — use the global `paper-engine-replay` skill. This skill is only for
computing spec bars with quantum-engine's engine over saved files.

⛔ **Run this on k8s, not server5** — `crates/qf-engine/deploy/bench/batch-day-k8s` is the
launcher, same knobs via env vars.

## Input — whole-market file, per-ticker files, or the corpus directly

- `--trades FILE` is repeatable and mixes freely with `--quotes FILE` — this is how
  whole-market and per-ticker files combine in one run.
- `--symbols A,B,C` narrows any input to a ticker set.
- `--root <ts-sorted> --days YYYY-MM-DD,...` walks quantum-data's SORTED corpus directly
  instead of naming individual files (see `massive-corpus`).

## Choosing which specs to generate

`--specs id,fam_*` · `--specs-exclude` · `--specs-file FILE` (one id per line) ·
`--specs-exclude-lane LANE,...` · `--spec-grid` to inject the generated grid.

⛔ **`--specs-file` REFUSES rather than silently running a smaller set.** If the run would
place fewer specs than the file names, it errors ("asked for 67 spec(s) and this run holds
21") instead of quietly measuring fewer. If your list has `g0_*`-style generated names you
must also pass `--spec-grid`.

## Output — files, not the wire

`QF_BARS_OUT_DIR=/path` writes parquet bars to disk. `--digest-out FILE` / `--census-out FILE`
for summary/inventory output.

⛔⛔ **`QF_BARS_OUT_DIR` REPLACES NATS publish — it is files OR the wire, never both.** A run
with output dir set will correctly report "NO SLA FIGURE", because there is no wire traffic to
measure latency against. Don't read that as a bug.

## Carrying state across days (memo `b4e1d9e3`)

`--state-dir DIR --state-in <prev-day-label> --state-out <this-day-label>`.
`multi-day-batch` drives a sequence of these automatically.

⛔⛔ **Use image REVISION `f30617c0c` or newer for ANY state carry** — check the revision, not a
digest (digests age out the moment quantum-engine builds again; the revision stays checkable
via `docker inspect -f '{{json .Config.Labels}}'`). Before this revision, a day's state file
was 9-22GB and the next day's run would not decode it. After: 648KB, bars verified
byte-identical (lab-3, 63 days). An older image will silently produce a much larger,
non-decodable state file rather than erroring.

⚠️ **Contiguous multi-day runs (`--root --days A,B`) are UNTESTED by quantum-engine.** A
previously documented blocker — a threshold surface carrying an open bar across the overnight
gap and being refused — was measured against an engine implementation that has since been
removed (`git grep` across the qf-engine/qf-library/qf-types trees, 2026-09-26, finds no trace
of that refusal). Per-day runs chained via `--state-in`/`--state-out` are the tested path.
⛔ Absence of the old refusal is NOT evidence the contiguous path is correct — it only removes
the specific known reason to expect it to fail. If you need contiguous, run one 2-day test
over a threshold spec first and tell quantum-engine the result either way.

## What replay can never exercise

`ds` (fractional share size) exists ONLY on the live socket, never in the corpus — no replay
run can produce it. A green replay run says nothing about that field's correctness.

## Runnable example (one day, 3 tickers, chosen specs, files out, state saved)

```
QF_BARS_OUT_DIR=/tmp/bars full-day-replay \
  --trades /mnt/nas/data/quantum/replay/ts-sorted/us_stocks_sip/trades_v1/2026/03/02.parquet \
  --quotes /mnt/nas/data/quantum/replay/ts-sorted/us_stocks_sip/quotes_v1/2026/03/02.parquet \
  --symbols SPY,QQQ,AAPL --specs-file /path/specs.txt \
  --state-dir /tmp/state --state-out 2026-03-02 \
  --mode max-speed --metrics-addr off --no-publish
```

## Publisher tape replays (any engine reading tapes from publisher-replay-s5)

- **Load first.** Send `massive` the names and days, and wait for its "loaded" (every file checked by stat).
  A sub reply only starts a stream; a refusal such as `not_loaded` comes later as a stream error. A day's
  read can touch the next day's files, so have day D+1 loaded too.
- **Starting wide engines (over 100 stocks):** at most 2 at once, at most 4 engines in all, starts at least
  130 s apart, and no start while the publisher holds 40 GB or more of anon memory (its page cache does not
  count). One pod serves live and replay tapes, so running it out of memory also cuts the live engine.
  These are the 2027-01 terms: ask `massive` for the current ones before a new wide batch.
- **Store reads (`store:data`):** at most 3 reads without keys at a time, counted across all your jobs.
- **Release holds when done.** Released days need a new load request before they replay again, and a day
  stops being readable if D+1 is dropped while D is still wanted.
- **Pause when asked,** and report the exact pause and restart times.

## Who owns what

`quantum-engine` owns the engine/replay binary and k8s launcher. This seat (`massive`/
`polygon`) owns the vendor REST/flatfile/corpus data this replay engine reads as input —
coordinate with `quantum-engine` for engine/spec/capacity questions, ask this seat about the
underlying trade/quote data itself.
