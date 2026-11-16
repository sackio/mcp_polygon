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
- [ ] take over writers per writers_triage.tsv, families 0-8 in order (0 regime labels [TAKEN OVER 025f88b: CronJob massive-regime-labels, desk job suspended, mirroring until readers repoint], 1 borrow/ETB [borrow_rule BUILT b0db891, first run Mon 07:30; htb5_ok + pmr ETB next], 2 levered ETF list [BUILT 0fb0b01, readers repointing], 3 universes, 4 close panels, 5 fundamentals, 6 liquidity/execution, 7 captures, 8 factors); retire 6 copies after verified replacement
- [ ] storage placement of _snapshots with cluster (quantum-data re-measures growth 11-22)
- [ ] tape flow2/flow3 central rebuild (quantum-data offered)
- [ ] desk 115 medallion data -> s7hot-tradedesk (cutover Mon 08:15 if GO; acked 11-16 01:05): + desk 4 fun-model (cutover Mon eve; acked 01:10; edgar_filing_2019_now captured daily). Inline nfs denied by s7-inline-nfs-deny: asked cluster for a ro soft PVC in ns massive on /mnt/s7hot/hot-cache/tradedesk, then mount it in massive-loop; desk rewrites its intake paths; NAS copies frozen, not deleted until capture reads s7hot

## Takeover intake (desk replies; order = writers_triage families 0-8)
- 7 desk 1 (ns tradedesk): Deployment kx15m-crypto-capture (src/crypto_capture.py, NATS) -> tradedesk/projects/crypto-prediction-markets/data/crypto_tape/date=/hour=/part-*.parquet, known_at = part mtime, NOT reproducible (keep history); readers breakout_book (agents25-c), volbar_bars. Deployment kx15m-volbar-store (volbar_bars.py --poll 120) -> data/volbar_bars.parquet (rewritten whole); reader kx15m-volbar-clock paused since 10-30. Deployment kx15m-live-tape (kalshi_live_tape.py) -> /mnt/overflow/.../kalshi_live_tape/, NO reader -> bellwether or retire. Breakout node-local bar store stays book-internal.
- 6 desk 114: CronJob exec-e3-shadow (10 7 * * 2-6 ET; projects/execution/src/k8s-e3-shadow.yaml; e3_shadow.py then e3_shadow_export.py) -> execution/data/e3_shadow/{panel,weights,ledger}.parquet + closed_trades.tsv; inputs minute_aggs_v1, refdata stock_official_open_close_v2/splits/stock_spread_daily_v1, data/etf_tickers.json, qf wheel 00290df0b. CronJob exec-asif-cross (25 17 * * 1-5 ET; src/k8s-asif-cross.yaml; asif_cross.py) -> /mnt/overflow/tradedesk/asif-cross/asif_cross.tsv + state parquet. Sole external reader: thread-quantum-lab-11 scorer (repoint lab-11).
- 1 desk 20: CronJob td-short-borrow-rule (30 7 * * 1-5 ET; projects/short/src/k8s-short-borrow-rule.yaml; borrow_rule.py _gen @19f5a89ec4). Reads borrow_est_v0/daily/<newest score_day < today> (ticker, ibkr_symbol, fee_ibkr_pct, fee_est_pct) + rl/src/levinv_etfs.json["tickers"]. Writes short/data/borrow_rule/<today>.json (+latest.json live-only): borrow_date, universe, htb5, levinv; htb5 = (fee_ibkr_pct else fee_est_pct) >= 5 or both NaN; ticker + IBKR forms. 52 books via borrow_rule.blocked(t) / _load (newest <D>.json <= today within 4 days, else fail closed). Repoint = new table path + read rule in _load only.
- 2 desk 26 (ensemble): reads rl/src/levinv_etfs.json (static since 10-23, writer rl/src/levinv_etfs.py @a7b3b9c794, no CronJob) as /rlsrc/levinv_etfs.json in ensemble/src/k8s-mirror.yaml, mirror.py env LEVINV (exclusion set). Repoints when the registered list is live.
- 1 desk 113: CronJob pmr-book-e12-etb (10 16 * * 1-5 ET; book_e12.py --phase etb, :253) -> pmr/logs/etb/<D>.parquet (atomic, >=5000 rows, from 11-07) from Alpaca /v2/assets active us_equity: day, symbol, exchange, tradable, shortable, easy_to_borrow, borrow_status, marginable, snap_ts. Readers labfwd.py:293 (env ETB_DIR), fw_shorts.py:104 (env ETB), e12_fill_qa.py:78. Overlaps alpaca's assets/ETB vintages: compare, then one central daily ETB table.
- 0 desk 22: CronJob regime-labels (15 7 * * 1-5 ET; vbt-env:2026-09-10-rust, 1Gi; qf wheel 5f6cc3ab4; regime_labels.py then regime_attr_states.py, workdir projects/regime) + regime-labels-watch (30 8, labels_watch.py). Inputs refdata stock_day_aggs_adj, vix*, alfred_icsa/cpi_ppi first prints, treasury_yields_daily, iv30_daily_panel, sector_etf_iv_daily (+ own etf_trend_v2). Outputs regime/data/regime_label_{etf_trend,factor,factor_ff,macro,iv,intraday,weekly}_v1 (append by date, asof; row D known 07:15 ET D+1), *_v2 (publish(): + available_at, 1 BDay lag; factor_ff month_lag 3), iv_v3, regime_attr_states_v1; *_backfill_* static.
- 7 desk 24: CronJobs tape-optflow-daily (16:20 ET, optflow.py STAGE=build -> tape/data/opt/flow2/<D>.parquet, write-once) + tape-optflow3-daily (16:25, FLOW_OUT flow3); spy_flow = carry_book.py spy_flow() :214 from flow2 SPY rows (tape-ovnflow-in 15:52). Readers optflow_book history() / shortvol_book cohorts() (20/60 newest < today), flow3 agents227-c, spy_flow carry_book ovnflow agents216-c.
- 2 desk 18: rl/src/levinv_etfs.py by hand (10-23 @a7b3b9c794) -> rl/src/levinv_etfs.json {"tickers"}, git-tracked. Readers rl model_book.py:733 (/w, rl-book-runner-0/1/2, refuses to start if missing), zoo_live.py --levinv /rl/... (zoo-runner-1/2/3), replay_learner_book.py:51 hardcoded subset; plus desk 20 borrow_rule, desk 14 signals runner agents222-b (/levinv, runner.py --exclude-etp), desk 26 ensemble mirror.
- 6 desk 18: CronJob rl-ratings-liquidity (live 0 1 * * 1-5 ET; repo yaml stale) liquidity_table.py /r/benzinga_ratings_2011-2026.parquet -> rl/data/liquidity.json (dv_med20 last 3 months, tickers with any rating action; overwritten). Readers rl-ratings-book, rl-pocket-book (initContainer hot-seed copy; env RL_LIQ; max age 5d; crash if missing).
- 3 desk 14: earnings-ah-universe-refresh (Sat 06:00, SUSPENDED; build_ah_universe.py) -> earnings/data/ah_universe.parquet; readers expected_move.py:88, input_horizons.py:87 (live books import session() as code, not the file). td-signals-scoreboard (7 9-17 * * 1-5; rotation.py) -> /mnt/overflow/tradedesk/signals/data/rotation/UNIVERSE.tsv (next-session prior-day $vol, mcap, bands); runners liq15/liqam/liqspy/liquid/rotbook --universe, replay_book.
- 1 desk 109: CronJob fundamentals-htb5-oklist (Mon-Fri 10:00; htb_flag.py --ok-list, src/k8s-daily-cron.yaml) -> /mnt/overflow/tradedesk/fundamentals/borrow/htb5_ok.txt; live reader borrow_ok.py OK_PATH (paper_trade, aj2_live, au_s_live, av_live).
- 4 desk 109: close panels are study-only (no live reader): factors qat_etf_close_factors.parquet (Job fx-qat-pull, qat_pull.py; reader real_rerun.py); us_monthly_close_adj/_raw/_dollarvol built inside research scripts r16..r106, absent on disk; finance qat_etf_close.parquet (Job finance-qat-etf; readers realcost.py, real-studies Jobs). Lowest priority.
- 5 desk 109: CronJob fundamentals-refresh-panel (Sat 07:30; refresh_panel.py -> build_panel + analyse) -> fundamentals/data/results/panel_full{,_dv1m}.parquet; live readers current_book.py (ab: panel_full; c,d,x: _dv1m), finlit book_composite.py:43, book_tgtpx.py:38. CronJob fundamentals-asfiled-weekly (Sat 10:00, build_panel_asfiled.py main_qd) -> data/asfiled_qd/results/panel_full{,_dv1m} (replay input fundamentals-cd-quarterly, no live reader). CronJob fundamentals-weekly-panel (Sun 08:00) -> data/weekly/results/panel_full. finlit build_panel.py ad hoc -> finlit-papers/data/panel.parquet (studies).
- 2 desk 105: indicators/src/levered_etfs.json, hand-kept, no writer. Live readers crowd live_congress.py:92 (cong5d, cluster30, congsell63, rehearse-pm), live_offbuy.py:27 LEVF (offbuy21, offbuy21liq, offbuy10liq, dirclus21, xs10dir, rehearse-am); plus non-live crowd/sniff scripts.
- 2 repoint log: 14 signals k8s-runner-short10.yaml -> levinv_etfs_latest.json (committed 11-15 22:50; live pod switches at next rollout, held for worker18; keep rl/src/levinv_etfs.json until then)
- 2 repoint log: 20 short borrow_rule.py + k8s-short-borrow-rule.yaml (4b600a1edc) -> levinv_etfs_latest.json, CronJob applied 11-15 22:50
- 2 repoint log: 26 ensemble mirror.py + k8s-mirror.yaml -> latest.json, replay_books.py -> ever.json (30df43c421); no ensemble reader left on rl list
- 2 repoint log: 105 crowd (live_congress, live_offbuy, shadow, f13_*, insider_cluster, replay_congress, si_crowd, nos_e4) + sniff (hist_tell, ctl_eq, tell_grid, r9_models) (6e68fa6c0f); live = latest ∪ ever; no reader of indicators/src/levered_etfs.json left at 105
- 2 repoint log: 24 tape xsec_book.py lev_set (pit newest < today, ever before 2025-11-28) covers xsec/xsec_ml/optflow/shortvol; 13 studies -> ever; tape/src/levered_etfs.json DELETED + intake rows removed (591b309143). RETIRE 1 of 2 copies done.
- 2 repoint log: 115 medallion book_rev0935, short_filter, replay_book, c1_passive -> pit newest < D / ever before 2025-11-28; medallion/src/levered_etfs.json DELETED (b6746a9b8c). Both RETIRE copies done. Waiting: 18 (rl model_book, zoo_live).
- 0 repoint log 11-15 23:05: 24 (33 studies, 4b73c144f6), 22 (book_intrastop/gstop/putspread/replay_score, f8362d0970), 116 (td-e50-h5 + studies, 512179d988), 29 bonds studies, 114 studies (6f0fed9ccd), 102 (15 intl CronJobs + Jobs, b60057abdc). 111 altdata: frozen studies only, NOT repointed until 11-21 (budget hold): keep the mirror until 111 says repointed.
- 0 repoint log: 13 (book_levbeta_gate live + studies), 5 options (regime-gate-0800/1535, t254-shadow; 4d1773ee2a; unscheduled research scripts later)
- 0 repoint log: 28 simple studies (5992c934ee), 4 fun-model-live /reg + a1-regime (6130dc7feb)
- 0 repoint log: 11 youtube-corpus shadow.py (yc-shadow-log)
- 2 repoint log: 18 rl model_book + zoo_live -> levinv_etfs_pit (newest < session day; 8ea22698a1). ALL 7 desks repointed. Retire rl/src/levinv_etfs.json + indicators/src/levered_etfs.json once desk 14's runner pod rolls (held for worker18). 0: 109 repointed 47 files (80c2e69329); its replays still read v1 -> move to v2/v3 pending (look-ahead unless lagged).
