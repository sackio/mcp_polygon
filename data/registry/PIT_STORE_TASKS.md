# Central PIT data store for book replays — canonical task list

Directive: Ben #massive 2026-11-15 17:04 (massive manages every non-market dataset any book reads, live or replay, no look-ahead);
#tradedesk 17:38 (desks consume and request data; data is centralized with massive). Mechanism: memo 7f9a2222.

DONE means: alpaca's unregistered-reads tracker
(/mnt/overflow/alpaca/historical-gate/runs/oneclock/_ref/unregistered_reads.tsv) shows 0 rows for live books; every intake
row is classified with no UNRESOLVED; every desk data writer is taken over by massive or registered as a producer; every
look-ahead flag is fixed or carries a named replacement.

## Done
- [x] single snapshotter, sha dedup, _captures.tsv, strict resolver asof.py (9d58dde)
- [x] MCP resolve_dataset_asof / read_dataset_asof deployed 11-15 17:29, verified by call
- [x] desk intake + intake_consolidate.py, per-desk intake/_status/, re-run every 10 min in massive-loop
- [x] loop pod mounts tradedesk/projects + quantum/lab/gpusearch read-only
- [x] availability rules for 29 refdata sets books read (9886d88)
- [x] quantum-data asof/ history merged (catalog_json, ticker_details_snapshot); _index.tsv path column (47a71c8)
- [x] borrow_est_v0_daily registered (external.json)
- [x] UNRESOLVED intake rows 244 -> 0 in the loop pod (11-15 20:29; LIVE-API, EXT-REGISTERED, CONFIG classes; apis releases mount; borrow_daily_v1 registered)

- [x] availability rules + owner for the remaining 55 rule-less meta entries (1a705ae)
- [x] alpaca unregistered_reads reconciled: 0 ACTION rows (reconcile_reads.py, 11-15 21:10; re-run after each tracker pass)
- [x] ticker_details_pit_v1 (as-of by date, daily 18:30) + related_companies LOOK-AHEAD trap; desks 14/20/109/11 told (a65e467)
- [x] store inputs (overflow/server4/5/6): 162 rows all classified (86 EXT-REGISTERED, 19 SNAPSHOT, 41 NO-SNAPSHOT, 16 BOOK-STATE), 11-15 22:00
- [x] MCP restarted 11-15 22:05: read_dataset_asof text fix + trigger_eval live (verified by call)
- [x] writer triage: 243 writers classified, list sent to tradedesk 22:45 (7a7e178)

## Open
- [ ] take over writers per writers_triage.tsv, families 0-8 in order (0 regime labels, 1 borrow/ETB, 2 levered ETF list, 3 universes, 4 close panels, 5 fundamentals, 6 liquidity/execution, 7 captures, 8 factors); retire 6 copies after verified replacement
- [ ] storage placement of _snapshots with cluster (quantum-data re-measures growth 11-22)
- [ ] tape flow2/flow3 central rebuild (quantum-data offered)

## Takeover intake (desk replies; order = writers_triage families 0-8)
- 7 desk 1 (ns tradedesk): Deployment kx15m-crypto-capture (src/crypto_capture.py, NATS) -> tradedesk/projects/crypto-prediction-markets/data/crypto_tape/date=/hour=/part-*.parquet, known_at = part mtime, NOT reproducible (keep history); readers breakout_book (agents25-c), volbar_bars. Deployment kx15m-volbar-store (volbar_bars.py --poll 120) -> data/volbar_bars.parquet (rewritten whole); reader kx15m-volbar-clock paused since 10-30. Deployment kx15m-live-tape (kalshi_live_tape.py) -> /mnt/overflow/.../kalshi_live_tape/, NO reader -> bellwether or retire. Breakout node-local bar store stays book-internal.
- 6 desk 114: CronJob exec-e3-shadow (10 7 * * 2-6 ET; projects/execution/src/k8s-e3-shadow.yaml; e3_shadow.py then e3_shadow_export.py) -> execution/data/e3_shadow/{panel,weights,ledger}.parquet + closed_trades.tsv; inputs minute_aggs_v1, refdata stock_official_open_close_v2/splits/stock_spread_daily_v1, data/etf_tickers.json, qf wheel 00290df0b. CronJob exec-asif-cross (25 17 * * 1-5 ET; src/k8s-asif-cross.yaml; asif_cross.py) -> /mnt/overflow/tradedesk/asif-cross/asif_cross.tsv + state parquet. Sole external reader: thread-quantum-lab-11 scorer (repoint lab-11).
- 1 desk 20: CronJob td-short-borrow-rule (30 7 * * 1-5 ET; projects/short/src/k8s-short-borrow-rule.yaml; borrow_rule.py _gen @19f5a89ec4). Reads borrow_est_v0/daily/<newest score_day < today> (ticker, ibkr_symbol, fee_ibkr_pct, fee_est_pct) + rl/src/levinv_etfs.json["tickers"]. Writes short/data/borrow_rule/<today>.json (+latest.json live-only): borrow_date, universe, htb5, levinv; htb5 = (fee_ibkr_pct else fee_est_pct) >= 5 or both NaN; ticker + IBKR forms. 52 books via borrow_rule.blocked(t) / _load (newest <D>.json <= today within 4 days, else fail closed). Repoint = new table path + read rule in _load only.
- 2 desk 26 (ensemble): reads rl/src/levinv_etfs.json (static since 10-23, writer rl/src/levinv_etfs.py @a7b3b9c794, no CronJob) as /rlsrc/levinv_etfs.json in ensemble/src/k8s-mirror.yaml, mirror.py env LEVINV (exclusion set). Repoints when the registered list is live.
