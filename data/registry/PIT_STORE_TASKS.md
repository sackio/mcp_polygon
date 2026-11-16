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

## Open
- [ ] next MCP restart deploys: read_dataset_asof non-parquet fix (de67425) + trigger_eval refactor of live_ingest (d9affb3, 7367f97; import-checked in container)
- [ ] ticker_details PIT rebuild by date from Massive; related_companies look-ahead trap (ticker-details-pit, 21:30)
- [ ] writer takeover triage → one list to tradedesk (writer-takeover-triage, 22:30)
- [ ] take over writers per the list (regime-labels, rl-ratings-liquidity, exec-e3-shadow, exec-asif-cross, ...)
- [ ] overflow / server4 / server6 store inputs: owners register or files move under a captured root
- [ ] storage placement of _snapshots with cluster (quantum-data re-measures growth 11-22)
- [ ] tape flow2/flow3 central rebuild (quantum-data offered)
