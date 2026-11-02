---
name: massive-datasets
description: Find an existing derived dataset before building or pulling one — the central dataset registry kept by the massive/polygon seat. Use BEFORE building any parquet, resampling bars, pulling FRED/Cboe/Benzinga/FX/crypto series, or asking "do we have X". Trigger phrases: dataset registry, catalog, do we have a parquet for, is there already a file, refdata, data/refdata, what datasets exist, reuse a dataset, duplicate data, where is the file for.
---

# massive-datasets — look here first

Authorized by Ben 2026-10-10 (#massive): datasets live once, centrally; a registry shows what exists so nobody
rebuilds it. This seat (`massive`) is gatekeeper and keeps the registry; `quantum-data` owns storage and
generation long-term. Everything below is MEASURED 2026-10-10 unless marked.

## Registry
- `/mnt/nas/data/code/forks/mcp_polygon/data/registry/catalog.json` — one entry per dataset: name, absolute path,
  rows, bytes, columns+types, min/max of the date column, mtime, and (where written) description, source,
  owner, refresh cadence, traps. `meta.json` next to it holds the hand-written fields.
- Datasets: `/mnt/nas/data/code/forks/mcp_polygon/data/refdata/*.parquet` and subdirectories (read in place, read-only).
- Find one: `python3 /mnt/nas/data/code/forks/mcp_polygon/data/registry/find.py <term> [term...]` — all terms must match name, description, column names, source, traps or consumers (no term = list all).

## Other primary sources (not copied into refdata)
`data/registry/sources.json` lists what mind (HTTP API + Postgres), quantum-data (qf-data lanes) and bellwether hold, with access path, traps and contact. Check it before asking those seats or building your own copy.

## Rules
1. Read in place. Do NOT copy a dataset into your project; reference the path.
2. Check `traps` and the date range before using; re-verify freshness (`max`, `mtime`) — many files are NOT in the nightly refresh.
3. Missing or stale? DM `massive` with the exact ask (series, range, frequency). Do not re-pull from the vendor or FRED yourself.
4. Raw vendor bytes are at `/mnt/store/zpolygon` (server5); quantum-data lanes at `/mnt/store/zquantum/qf-data` — see `massive-features` and `massive-corpus`. This registry covers derived/reference files.
5. Publishing your own dataset: see `massive-dataset-publish`.

## Scope — what is and is not a dataset
- IN: derived/reference series, built parquets, cleaned vendor extracts that more than one desk could read.
- OUT: book state (fills, ledgers, positions, journals); live-engine bar specs (quantum-engine, `massive-live`); per-study scratch.
- Registered inputs are exempt from "measure it yourself": that rule is about FINDINGS. Use a registered dataset as-is; verify its traps, don't rebuild it.

## Freshness, frozen files, today's session
- `find.py` prints STALE (refresh cadence missed) and FROZEN@<end> (refresh=none: coverage ends there, it is NOT live).
- Private copies of nightly series go stale silently (options desk 2026-10-10: a private daily file frozen at 09-02 priced a signal against a 36-day-old spot). Read the registered path.
- Nightly files cannot hold the current session (refdata_refresh 06:30 ET; raw lanes land ~01:00-04:00 ET next day). Pattern for "today": history from the registry up to the last date in the file, the current session from the API (Massive REST `get_aggs` / grouped daily, or quantum-engine live bars via `massive-live`), splice on date with the registry winning for any date it has. Never invent a second history source.
- Raw vendor lanes (`kind: lane` in the catalog): `lane_*` entries give root path and traps; server5-local ones are host-only (not reachable from pods that mount only /mnt/nas or mcp_polygon/data).

## Placement
Desks' pods mount mcp_polygon/data (not other projects). Files are registered by reference where built. A desk needing pod reachability asks `massive`; small/medium files are copied to `data/refdata/desks/<desk>/` by `massive` (registry then points to the copy; the desk repoints and deletes its own). Scheduled refresh of a registered file by its declared builder is allowed in place; a schema/semantics change needs a v2 name.
