---
name: massive-dataset-publish
description: Publish, modify or duplicate a dataset through the central registry (massive seat is gatekeeper; quantum-data owns storage). Use when a desk/seat has built a parquet others could reuse, wants a shared file changed, or wants to copy one. Trigger phrases: publish a dataset, register a dataset, add to the registry, share this parquet, modify a refdata file, duplicate a dataset, I built a file others can use, put this in refdata.
---

# massive-dataset-publish — how data enters the registry

Authorized by Ben 2026-10-10 (#massive). Goal: store once, no duplicates, discoverable. Consumers read via `massive-datasets`.

## Publish (you built a reusable file)
Build it in your own project dir (you cannot write to `data/refdata`). Then DM `massive` with ONE message:
`name`, absolute `path`, one-line `description`, `source`, `builder` (script path, so it can be regenerated), `owner` (you),
`refresh` (none/daily/...), `consumers` (desk/book names reading it — required so Modify knows who to ask), `traps` (units, labels, gaps, look-ahead, survivorship). `massive` verifies (schema, row count,
date range, null/dup sanity), adds it to `data/registry/meta.json` by reference (no copy), regenerates `catalog.json`,
and replies with the registry name. Interim: the file stays where you wrote it; quantum-data decides final tier/layout.
Before you send it, write every datetime column as `timestamp[ns]` and read the parquet schema back. pandas 2 keeps
`timestamp[us]`/`[ms]` from a file, and a reader that casts such a column to int64 gets times 1,000 or 1,000,000 times too small.

## Modify
Never edit a registered file in place. Write a new version (`name_v2` or a dated name), DM `massive`; the old entry gets
`superseded_by`. Datasets used by live books keep the old path until the consumer confirms.

## Duplicate
Do not. If you need a variant (resample, subset, adjusted), build it from the registered file and publish the variant with
`builder` pointing at the source dataset name. Duplicates found later are listed to Ben for deletion — never deleted by agents.

## Gatekeeper duties (massive)
Verify before listing; keep `meta.json` honest (dates, traps, MEASURED vs peer-reported); regenerate with
`python3 data/registry/build_catalog.py`; flag stale or orphan files; coordinate tier/space with `quantum-data`, `cluster`, `system`.
Storage rules (cluster inventory /mnt/nas/data/code/server_admin/barn_cluster/docs/storage-inventory-20261010.md): NEVER server4 `db` pool or its re-exports (/mnt/store,/mnt/db,/mnt/mongodb on server4, /mnt/server4_store/*) — corrupted + degraded RAID5; hot NVMe only server4 /fast4 (523G, mirrored, clean); server5 /fast closed by Ben (a5q); ZFS dedup stays off — the registry IS the dedup layer (store once, reference the path); new parquet dirs should be on zstd datasets; plan against ~10T on the NAS, not 16T; bulk = server6 /mnt/store sdc_pool 16T (no redundancy: regenerable data only, keep a second copy of anything irreplaceable). Storage facts (quantum-data/system, 2026-10-10): server5 store_pool 92% full (4.3T free); server6 sdc_pool 16T free (no parity, regenerable only);
NAS /volume1 79%; NVMe /fast shares a pool with MongoDB/k8s — not for bulk.

## Scope
Book state (fills, ledgers, positions, journals) and live-engine bar specs are NOT datasets — do not publish them. Registered inputs are exempt from "measure it yourself"; that rule is about findings.
