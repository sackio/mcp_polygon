# As-of index — contract B2 (engine-scaling.md; massive/p0dn, 2026-12-05)

Every registry id resolves through `asof.resolve(id, t)`. qf-engine reads the same on-disk index this file describes.
`asof.resolve_index()` (Python) is the parity oracle; `tests/test_asof_b2.py` + `tests/asof_fixture/` are the shared checks.

## Where

`/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_asof_index/` (NAS). Built by `data/registry/asof_index.py`, every 10 min
in the massive-loop `snapshot_inplace` line (`k8s/jobs.tsv`), after the snapshot writer. A file is rewritten only when its
content changes, atomically (`.part` then rename).

## Files

`<id>.tsv` — one per INDEXED id. Tab-separated, header row, rows sorted ascending by `known_at`.

| column | meaning |
|---|---|
| `known_at` | RFC3339 UTC, microseconds, `Z`, fixed width 27 (`2026-11-16T14:30:00.000000Z`). The first instant the row may be read. String order is time order. Sub-µs times are rounded UP. |
| `path` | what to read. `git:<repo>@<sha>:<file>` for git_commit rows. Empty for `retired`. |
| `sha256` | capture hash (capture rows) or commit sha (git rows); may be empty. |
| `basis` | see below |
| `row_col` | set ⇒ the reader MUST filter rows (see basis). Empty ⇒ read the file as is. |
| `prefix_bytes` | set ⇒ read only the first N bytes of `path` (exact superseded capture of an append log). |
| `note` | the rule applied, in words. |

`_ids.tsv` — EVERY registry id (catalog.json ∪ asof_inputs.tsv): `id status basis n first_known_at last_known_at reason`.
`status` is `indexed` or `refused`. A refused id has no `<id>.tsv`.

## Resolve rule

`resolve(id, t)` = the LAST row with `known_at <= t` (equal `known_at`: the later row wins).
No such row ⇒ refused, reason `before first known_at <first>`. Not indexed ⇒ refused with the `_ids.tsv` reason.
A `retired` row ⇒ refused from its `known_at` on. **Nothing defaults to D 00:00**: every `known_at` comes from a capture
time, a registered file_rule with an explicit `at`, a committer date, or a registered `pit_from`.

## basis

| basis | known_at | reader |
|---|---|---|
| `capture` | snapshot capture_at (= source mtime when copied) | read `path` |
| `file_rule` | `visible.visible_file()`: date in the name + `file_rule.bdays` at `file_rule.at` ET, `max_mtime_from` ⇒ not before mtime | read `path` |
| `git_commit` | committer date | read the file at that commit |
| `row_rule` | registered `pit_from` | live file; keep rows the registry row rule makes visible at t (`visible.visible`; `row_col` = its availability column). Never unfiltered. |
| `append_live` | last capture + 1 µs | live append-only log; keep rows with `row_col <= t` |
| `retired` | retire instant + 1 µs | refused |

## Refusals (why an id has no history)

No machine-readable known_at_rule (no `asof_cadence` / `avail_col`), REPLAY-UNSAFE, a row rule with no `pit_from` (the replay
door refuses those too), a file_rule with no explicit `at`, not in the catalog and never snapshotted, or a vendor market
corpus (zpolygon, ts-sorted, zticker: qf-engine carries those as market subjects, so they are not ref inputs). The fix for an
id is a registered rule or a snapshot, never a default.

## Checks (`tests/test_asof_b2.py`)

1. fixture: `tests/asof_fixture/expected.tsv` row for row (qf-engine runs the same table).
2. shift: at each `known_at` k, resolve(k) serves k's row; at k − 1 µs nothing stamped after t is served, for every fixture and
   live id. RED controls: a resolver serving the next capture, and one using `<` for `<=`, must both be caught.
3. parity: snapshot ids, index vs the legacy `_captures.tsv` resolver, at 3 sim times.
4. receipts: every id at 3 sim times ⇒ `receipts_b2/b2_resolve_<date>.tsv` (a path or a named reason; no unfiltered live file).
