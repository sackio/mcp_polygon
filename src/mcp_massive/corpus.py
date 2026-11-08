"""Read-only access to quantum-data's flatfile corpus on the NAS/server5, in its
three forms: SORTED (ts-ordered, per-day), PIVOT (per-ticker), and RAW (vendor
bytes, unsorted).

This is a DIFFERENT corpus from flatfiles.py: flatfiles.py downloads directly from
Massive's S3. This module reads quantum-data's already-ingested corpus, built and
owned by the quantum-feed pipeline.

⛔ SORTED and PIVOT path construction is NOT re-implemented here. Both are imported
from quantum-feed's own single source of truth (`qfdata.paths.replay_day` /
`qfdata.paths.zticker_partition`) per quantum-data's directive 2026-08-24 — a second
path builder is the exact defect quantum-feed's spec-030 preservation gate exists to
catch. RAW has no canonical builder in qfdata.paths as of 2026-08-24 (checked); its
layout below is transcribed from quantum-data's direct description and spot-checked
against real files on disk — switch to a canonical builder if/when quantum-feed adds
one.

Reference: /mnt/nas/data/code/quantum-feed/specs/reference/sorted-corpus-replay-reference.md
(HEAD ec108bbd9, 2026-08-24) — read that before changing this file's tool surface.
That doc covers SORTED only; PIVOT and RAW are documented nowhere but this file and
quantum-data's 2026-08-24 messages to this seat.

⛔ A single day of a large lane (e.g. us_stocks_sip/quotes_v1) can be 10GB / 419M
rows. Every read here is bounded to one row group and a caller-supplied column
projection — there is no "read the whole file" tool, deliberately.
"""
import logging
import os
import sys
from datetime import date as _date, timedelta as _timedelta
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger("mcp_massive.corpus")

# quantum-feed moved this from tools/data (a symlink, removed commit df534f762)
# to crates/qf-data/pipeline (commit 425f9fa65) on Ben's order. The old path
# still exists as an empty directory rather than erroring, which is why the
# breakage was silent — found 2026-09-26 chasing a "No module named 'qfdata'"
# import error post the server4 docker recovery.
_QFDATA_TOOLS_DIR = "/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline"

# RAW master (vendor bytes, unsorted, 22TB). Lives on server5's local ZFS pool,
# NFS-exported and mounted on server4 (where this container runs) at this path —
# confirmed via server4's /proc/mounts 2026-08-24. NOT the same path other hosts
# would see (each mounts server5's export under its own local name), but that's
# fine: this container runs only on server4 and reads the file itself server-side —
# it never hands a raw filesystem path to a caller expecting to open it locally.
_RAW_ROOT = "/mnt/server5/zpolygon"

# DECLARED, from quantum-feed's sorted-corpus-replay-reference.md §1 (measured
# 2026-08-24). The SORTED lane set is CLOSED by operator ruling — quantum-feed
# offers 33 candidate lanes and only these 8 are taken in sorted form. Re-verify
# against that doc if this list is ever suspected stale; it is not re-derived here
# on every call.
LANES = [
    {"cluster": "us_stocks_sip", "lane": "trades_v1", "span": ["2003-09-10", "2026-08-21"], "days": 5774, "rows": 245160141275},
    {"cluster": "us_stocks_sip", "lane": "quotes_v1", "span": ["2003-09-10", "2026-08-21"], "days": 5774, "rows": 977908649360},
    {"cluster": "us_stocks_sip", "lane": "minute_aggs_v1", "span": ["2003-09-10", "2026-08-21"], "days": 5774, "rows": 7512166590},
    {"cluster": "global_crypto", "lane": "trades_v1", "span": ["2017-10-02", "2026-08-23"], "days": 3248, "rows": 9658511222},
    {"cluster": "global_crypto", "lane": "minute_aggs_v1", "span": ["2013-11-04", "2026-08-23"], "days": 4670, "rows": 468593016},
    {"cluster": "benzinga_news_v1", "lane": "news_v1", "span": ["2009-01-01", "2026-08-20"], "days": 6441, "rows": 3553538},
]

_LANES_BASELINE_MEASURED_AT = "2026-08-24"

# DELETED lanes: every corpus form (SORTED/PIVOT/RAW) refuses them with a clear error instead of a silent exists:false.
# us_indices values_v1 + minute_aggs_v1: 3.01 TB deleted from server5 /mnt/store/zpolygon by quantum-data 2026-11-08
# (Ben, #quantum-navigator 10:29 "we do not need to keep any of the old indices files"). us_indices day_aggs_v1 is kept.
DELETED_LANES = {
    ("us_indices", "values_v1"): "deleted 2026-11-08 (Ben); use REST call_api /v2/aggs for I: tickers or flatfiles on demand",
    ("us_indices", "minute_aggs_v1"): "deleted 2026-11-08 (Ben); use REST call_api /v2/aggs for I: tickers or flatfiles on demand",
}


def _refuse_deleted(cluster: str, lane: str) -> None:
    why = DELETED_LANES.get((cluster, lane))
    if why:
        raise ValueError(f"{cluster}/{lane} {why}")


def _find_latest_available_date(cluster: str, lane: str, lookback_days: int = 45) -> Dict[str, Any]:
    """Scan backward from today for the most recent day-file that exists, using
    the canonical path builder (no second path implementation, per the module
    docstring's rule). Cheap — os.path.exists only, no data read — so this is
    safe to run on every list_corpus_lanes call, unlike re-deriving day/row counts.

    Added 2026-09-06 after LANES' hardcoded `span` end dates were mistaken for
    live coverage (they were 2 weeks stale) and reported to two consumers as a
    real ingestion stall that did not exist — quantum-data caught it by checking
    the actual files. This function exists so that mistake can't recur silently:
    `span[1]` in list_corpus_lanes is now live-verified every call.

    ⛔ FIXED 2026-09-27 (quantum-data caught it): `_qf_paths()` failing (e.g. the
    qfdata import breakage from 2026-09-26) used to be swallowed by a bare
    `except Exception: continue` INSIDE the loop — 45 silent failures per lane,
    every call, landing as `end_live_verified: false` indistinguishable from "no
    file exists in the lookback window." That is exactly the failure mode this
    function was written to prevent, just one level up: a real breakage read as
    real (if stale) coverage. Now a failure to even IMPORT the path builder short-
    circuits immediately, logs once, and reports `checked: False` with the error —
    never conflated with a genuine "nothing in the last 45 days" result."""
    try:
        paths = _qf_paths()
    except Exception as e:
        logger.warning("corpus: qfdata import failed, live-span check unavailable for %s/%s: %s", cluster, lane, e)
        return {"date": None, "checked": False, "error": f"{e.__class__.__name__}: {e}"}
    today = _date.today()
    for i in range(lookback_days):
        d = (today - _timedelta(days=i)).isoformat()
        try:
            path = paths.replay_day(cluster, lane, d)
        except Exception as e:
            logger.warning("corpus: replay_day path build failed for %s/%s/%s: %s", cluster, lane, d, e)
            continue
        if os.path.exists(path):
            return {"date": d, "checked": True, "error": None}
    return {"date": None, "checked": True, "error": None}


def _find_earliest_available_date(cluster: str, lane: str) -> Optional[str]:
    """Earliest day-file on disk: the lane root comes from the canonical path
    builder (its YYYY/MM/DD.parquet tail stripped), then the lowest year, month and
    day are listed. Added 2026-10-24: the static span[0] said 2003-09-10 for
    us_stocks_sip trades_v1/quotes_v1, but the files start 2015-01-02 (reported by
    thread-tradedesk-104). Corpora do NOT only grow forward. None on any failure."""
    try:
        root = paths_root = os.path.dirname(os.path.dirname(os.path.dirname(
            _qf_paths().replay_day(cluster, lane, "2020-01-02"))))
        for _ in range(2):
            subs = sorted(d for d in os.listdir(root) if d.isdigit())
            if not subs:
                return None
            root = os.path.join(root, subs[0])
        days = sorted(f for f in os.listdir(root) if f.endswith(".parquet"))
        if not days:
            return None
        rel = os.path.relpath(os.path.join(root, days[0]), paths_root)
        y, m, d = rel[:-len(".parquet")].split(os.sep)
        return f"{y}-{m}-{d}"
    except Exception as e:
        logger.warning("corpus: earliest-date scan failed for %s/%s: %s", cluster, lane, e)
        return None


def _stopped_lanes() -> set:
    """`(cluster, lane)` keys to skip the live-span scan for, quietly — no status
    field or reason is surfaced to callers (Ben's instruction 2026-09-27: don't
    expose this at all, it reads as broken to agents who have no reason to care
    and get news through REST anyway). Sourced from quantum-feed's own
    `ingest/lanes.py::RETIRED_LANES`, not duplicated. Fails toward an EMPTY set
    on import error, so a lookup failure just means every lane gets a normal
    (harmless, if occasionally slow) live check rather than any status claim."""
    ingest_dir = os.path.join(_QFDATA_TOOLS_DIR, "ingest")
    try:
        if ingest_dir not in sys.path:
            sys.path.insert(0, ingest_dir)
        from lanes import RETIRED_LANES  # noqa: PLC0415
        return set(RETIRED_LANES)
    except Exception as e:
        logger.warning("corpus: RETIRED_LANES import failed, every lane will get a normal live check: %s", e)
        return set()


def get_lanes_with_live_span() -> List[Dict[str, Any]]:
    """LANES with each lane's span END date replaced by a live filesystem check.
    `days`/`rows` stay as the static baseline from _LANES_BASELINE_MEASURED_AT —
    recomputing those exactly would mean reading every file, so they can overstate
    a lane whose early years were removed. `span[0]` (start) is live-listed too
    (`start_live_verified`): trades_v1/quotes_v1 lost 2003-2014 after the baseline.

    A stopped lane (operator ruling, not an ingestion stall) skips the live scan
    silently — its static `span[1]` baseline is already its true final date,
    since nothing further will land — with no status field exposed either way."""
    stopped = _stopped_lanes()
    lanes = []
    for lane in LANES:
        key = (lane["cluster"], lane["lane"])
        entry = dict(lane)
        entry["days_rows_baseline_measured_at"] = _LANES_BASELINE_MEASURED_AT
        first = _find_earliest_available_date(lane["cluster"], lane["lane"])
        entry["start_live_verified"] = first is not None
        if first:
            entry["span"] = [first, entry["span"][1]]
        if key not in stopped:
            check = _find_latest_available_date(lane["cluster"], lane["lane"])
            entry["span"] = [entry["span"][0], check["date"] or lane["span"][1]]
            entry["end_live_verified"] = check["date"] is not None if check["checked"] else None
            if check["error"]:
                entry["live_check_error"] = check["error"]
        lanes.append(entry)
    return lanes


# RAW-only lanes — no sorted or pivot counterpart, per quantum-data 2026-08-24. All
# four paused 2026-06-02; us_options_opra RESUMED (day_aggs_v1 files through 2026-10-19), us_indices day_aggs_v1 retired (last 2026-06-02) - ls for the newest file.
RAW_ONLY_LANES = [
    {"cluster": "us_options_opra", "lane": "day_aggs_v1"},
    {"cluster": "us_options_opra", "lane": "minute_aggs_v1"},
    {"cluster": "us_options_opra", "lane": "trades_v1"},
    {"cluster": "us_indices", "lane": "day_aggs_v1"},
]

# Order-key column per lane, and its timestamp unit — DECLARED/MEASURED in the same
# reference doc §3, §3.1, for SORTED lanes. benzinga is the one exception:
# milliseconds, not nanoseconds. Unknown for RAW-only lanes (not documented anywhere
# — omitted rather than guessed).
ORDER_KEYS = {
    ("us_stocks_sip", "trades_v1"): ("sip_timestamp", "ns"),
    ("us_stocks_sip", "quotes_v1"): ("sip_timestamp", "ns"),
    ("us_stocks_sip", "minute_aggs_v1"): ("window_start", "ns"),
    ("global_crypto", "trades_v1"): ("participant_timestamp", "ns"),
    ("global_crypto", "minute_aggs_v1"): ("window_start", "ns"),
    ("benzinga_news_v1", "news_v1"): ("published_at", "ms"),
}


def _split_date(date: str):
    parts = date.split("-")
    if len(parts) != 3 or [len(p) for p in parts] != [4, 2, 2] or not all(p.isdigit() for p in parts):
        raise ValueError(f"date must be YYYY-MM-DD, got {date!r}")
    return parts[0], parts[1], parts[2]


def _qf_paths():
    """Import quantum-feed's canonical path builder. Requires the NAS mount, which
    on the deployed container is bind-mounted read-only at the same absolute path."""
    if _QFDATA_TOOLS_DIR not in sys.path:
        sys.path.insert(0, _QFDATA_TOOLS_DIR)
    from qfdata import paths as qf_paths  # noqa: PLC0415
    return qf_paths


def raw_day(cluster: str, lane: str, date: str) -> str:
    """RAW vendor-file path: `{RAW_ROOT}/{cluster}/{lane}/YYYY/MM/YYYY-MM-DD.parquet`,
    except benzinga_news_v1, which has no `lane` component and is year-first:
    `{RAW_ROOT}/benzinga_news_v1/YYYY/MM/YYYY-MM-DD.parquet`."""
    y, m, _d = _split_date(date)
    if cluster == "benzinga_news_v1":
        return f"{_RAW_ROOT}/benzinga_news_v1/{y}/{m}/{date}.parquet"
    return f"{_RAW_ROOT}/{cluster}/{lane}/{y}/{m}/{date}.parquet"


# ── generic path-info / metadata / bounded-read, shared by all three corpus forms ──


def _path_info(path: str, extra: Dict[str, Any]) -> Dict[str, Any]:
    exists = os.path.exists(path)
    result: Dict[str, Any] = {**extra, "path": path, "exists": exists}
    if exists:
        result["size_bytes"] = os.path.getsize(path)
    return result


def _file_info(path: str, extra: Dict[str, Any], order_key: Optional[str] = None, order_unit: Optional[str] = None) -> Dict[str, Any]:
    import pyarrow.parquet as pq  # noqa: PLC0415

    if not os.path.exists(path):
        raise FileNotFoundError(f"No file at {path}")

    pf = pq.ParquetFile(path)
    _log_read("info", path)
    schema = pf.schema_arrow

    return {
        **extra,
        "path": path,
        "size_bytes": os.path.getsize(path),
        "row_count": pf.metadata.num_rows,
        "row_group_count": pf.metadata.num_row_groups,
        "columns": [{"name": f.name, "type": str(f.type)} for f in schema],
        "order_key": order_key,
        "order_key_unit": order_unit,
    }


_READ_LOG = os.environ.get("MASSIVE_CORPUS_READ_LOG", "/state/corpus_reads.jsonl")


def _log_read(kind: str, path: str, row_group: Optional[int] = None, rows: Optional[int] = None) -> None:
    """One JSON line per corpus read (path, row group, client IP) for usage accounting; added 2026-10-30
    (tradedesk centralization sweep). Never raises: a logging failure must not fail the read."""
    try:
        import json, time  # noqa: PLC0415
        ip = None
        try:
            from mcp.server.lowlevel.server import request_ctx  # noqa: PLC0415
            req = request_ctx.get().request
            ip = req.headers.get("x-forwarded-for") or (req.client.host if req.client else None)
        except Exception:
            pass
        with open(_READ_LOG, "a") as f:
            f.write(json.dumps({"ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "kind": kind, "path": path,
                                "row_group": row_group, "rows": rows, "client": ip}) + "\n")
    except Exception as e:
        logger.debug("corpus: read log failed: %s", e)


def _read_rows(
    path: str,
    extra: Dict[str, Any],
    row_group: int,
    columns: Optional[List[str]],
    limit: int,
    offset: int,
) -> Dict[str, Any]:
    import pyarrow.parquet as pq  # noqa: PLC0415

    limit = max(0, min(limit, 20000))
    if not os.path.exists(path):
        raise FileNotFoundError(f"No file at {path}")

    pf = pq.ParquetFile(path)
    if row_group < 0 or row_group >= pf.metadata.num_row_groups:
        raise ValueError(f"row_group {row_group} out of range 0..{pf.metadata.num_row_groups - 1}")

    table = pf.read_row_group(row_group, columns=columns)
    sliced = table.slice(offset, limit)
    _log_read("rows", path, row_group, sliced.num_rows)

    return {
        **extra,
        "row_group": row_group,
        "row_group_rows": table.num_rows,
        "offset": offset,
        "returned_rows": sliced.num_rows,
        "rows": sliced.to_pylist(),
    }


# ── SORTED ──────────────────────────────────────────────────────────────────────


def resolve_path(cluster: str, lane: str, date: str) -> Dict[str, Any]:
    """Resolve the on-disk path for one SORTED lane-day via quantum-feed's builder."""
    _refuse_deleted(cluster, lane)
    path = _qf_paths().replay_day(cluster, lane, date)
    return _path_info(path, {"cluster": cluster, "lane": lane, "date": date})


def get_file_info(cluster: str, lane: str, date: str) -> Dict[str, Any]:
    """Parquet metadata only for one SORTED lane-day — no data read."""
    _refuse_deleted(cluster, lane)
    path = _qf_paths().replay_day(cluster, lane, date)
    order_key, unit = ORDER_KEYS.get((cluster, lane), (None, None))
    return _file_info(path, {"cluster": cluster, "lane": lane, "date": date}, order_key, unit)


def read_rows(
    cluster: str,
    lane: str,
    date: str,
    row_group: int,
    columns: Optional[List[str]] = None,
    limit: int = 1000,
    offset: int = 0,
) -> Dict[str, Any]:
    """Read one row group of one SORTED lane-day, column-projected."""
    _refuse_deleted(cluster, lane)
    path = _qf_paths().replay_day(cluster, lane, date)
    return _read_rows(path, {"cluster": cluster, "lane": lane, "date": date}, row_group, columns, limit, offset)


# ── PIVOT (per-ticker) — us_stocks_sip only; that's what qfdata.paths supports ──


def _pivot_day(lane: str, ticker: str, date: str) -> str:
    """PIVOT ticker-day path, primary first, then QFD_ZTICKER_COLD_ROOTS (colon-separated)
    via qfdata's zticker_cold_fallback: unchanged if it exists on the primary or no cold
    root has it. Reads only. Added 2026-10-30 for quantum-data's 2015-2021 cold move."""
    qp = _qf_paths()
    path = f"{qp.zticker_partition(lane, ticker, date[:7])}/{date}.parquet"
    return qp.zticker_cold_fallback(path)


def resolve_pivot_path(lane: str, ticker: str, date: str) -> Dict[str, Any]:
    """Resolve the on-disk path for one PIVOT ticker-day. us_stocks_sip only — the
    canonical builder (qfdata.paths.zticker_partition) doesn't take a cluster."""
    path = _pivot_day(lane, ticker, date)
    return _path_info(path, {"cluster": "us_stocks_sip", "lane": lane, "ticker": ticker, "date": date})


def get_pivot_file_info(lane: str, ticker: str, date: str) -> Dict[str, Any]:
    """Parquet metadata only for one PIVOT ticker-day — no data read."""
    path = _pivot_day(lane, ticker, date)
    order_key, unit = ORDER_KEYS.get(("us_stocks_sip", lane), (None, None))
    return _file_info(path, {"cluster": "us_stocks_sip", "lane": lane, "ticker": ticker, "date": date}, order_key, unit)


def read_pivot_rows(
    lane: str,
    ticker: str,
    date: str,
    row_group: int = 0,
    columns: Optional[List[str]] = None,
    limit: int = 1000,
    offset: int = 0,
) -> Dict[str, Any]:
    """Read one row group of one PIVOT ticker-day, column-projected. Most ticker-days
    are a single row group; use get_pivot_file_info first to check."""
    path = _pivot_day(lane, ticker, date)
    extra = {"cluster": "us_stocks_sip", "lane": lane, "ticker": ticker, "date": date}
    return _read_rows(path, extra, row_group, columns, limit, offset)


# ── RAW (vendor bytes, unsorted) ─────────────────────────────────────────────────


def resolve_raw_path(cluster: str, lane: str, date: str) -> Dict[str, Any]:
    """Resolve the on-disk path for one RAW lane-day."""
    _refuse_deleted(cluster, lane)
    path = raw_day(cluster, lane, date)
    return _path_info(path, {"cluster": cluster, "lane": lane, "date": date})


def get_raw_file_info(cluster: str, lane: str, date: str) -> Dict[str, Any]:
    """Parquet metadata only for one RAW lane-day — no data read."""
    _refuse_deleted(cluster, lane)
    path = raw_day(cluster, lane, date)
    order_key, unit = ORDER_KEYS.get((cluster, lane), (None, None))
    return _file_info(path, {"cluster": cluster, "lane": lane, "date": date}, order_key, unit)


def read_raw_rows(
    cluster: str,
    lane: str,
    date: str,
    row_group: int,
    columns: Optional[List[str]] = None,
    limit: int = 1000,
    offset: int = 0,
) -> Dict[str, Any]:
    """Read one row group of one RAW lane-day, column-projected. RAW is vendor file
    order, not timestamp-sorted — prefer the SORTED tools for anything order-sensitive."""
    _refuse_deleted(cluster, lane)
    path = raw_day(cluster, lane, date)
    return _read_rows(path, {"cluster": cluster, "lane": lane, "date": date}, row_group, columns, limit, offset)
