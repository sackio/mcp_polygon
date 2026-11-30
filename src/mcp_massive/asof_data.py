"""As-of reads of registered refdata collections (Ben #alpaca 2026-11-15: centralise point-in-time inputs for replays).
Snapshots are written by data/registry/snapshot_inplace.py (single writer); the rule lives in data/registry/asof.py and is
imported, never re-implemented. Inside the container the repo is /app; paths returned to callers are the fleet (NAS) paths."""
import os, sys
import pyarrow.parquet as pq
NAS = '/mnt/nas/data/code/forks/mcp_polygon/'
HERE = '/app/' if os.path.isdir('/app/data/registry') else NAS
sys.path.insert(0, HERE + 'data/registry')
import asof as _asof  # noqa: E402
import visible as _vis  # noqa: E402
import numpy as np  # noqa: E402
ROOT = HERE + 'data/refdata/_snapshots/'
MAX_ROWS = 20000


def _versioned(collection: str):
    """(path, rule, kind) for a versioned dataset (latest_per + avail_col): kind 'file' for a single local .parquet (read
    here), 'dir' for a directory of files (quantum-reviewer 11-25: SQL only, deduped per latest_per). Else None."""
    try:
        e = _vis._entry(collection); r = _vis.rule(collection)
    except Exception:
        return None
    p = e.get('path')
    if not (r.get('latest_per') and r.get('avail_col') and isinstance(p, str)):
        return None
    if 'YYYY' in p:   # dated-file template (stock_day_aggs_final_v1 .../YYYY/MM/YYYY-MM-DD.parquet; thread-quantum-data-3 11-30): the dir above the first date segment
        return p.split('YYYY')[0].rstrip('/'), r, 'dir'
    if p.endswith('.parquet'):
        return (p, r, 'file') if os.path.isfile(p) else None
    return p.rstrip('/'), r, 'dir'


def _sql(collection, path, kind, T, r):
    """DuckDB query returning exactly the visible rows: the visibility predicate AND the newest version per latest_per."""
    s = _vis.visible_sql(collection, T)
    src = path if kind == 'file' else path + '/**/*.parquet'
    part = ', '.join(f'"{c}"' for c in r['latest_per'])
    return (f"SELECT * FROM read_parquet('{src}') WHERE {s['where']} "
            f"QUALIFY row_number() OVER (PARTITION BY {part} ORDER BY {s['visible_at']} DESC) = 1")


def resolve(collection: str, as_of: str) -> dict:
    r = _asof.resolve(collection, as_of, root=ROOT)
    if not r.get('path') and str(r.get('reason', '')).startswith('not snapshotted'):
        v = _versioned(collection)
        if v:   # versioned: every version carries its own availability; rows come from visible(), not a snapshot
            T = _asof._ts(as_of); p, ru, kind = v
            out = {'collection': collection, 'as_of': T.isoformat(), 'path': p, 'mode': 'versioned' if kind == 'file' else 'versioned_dir',
                   'rule': f"newest row per {ru['latest_per']} with visible_at <= as_of (avail_col {ru['avail_col']}, cadence {ru['asof_cadence']})",
                   'duckdb_sql': _sql(collection, p, kind, T, ru)}
            if kind == 'file': out['local_path'] = p
            else: out['note'] = 'directory dataset: not read through this tool; run duckdb_sql, or load() -> visible.visible() in Python'
            return out
    if r.get('path'):
        r['local_path'] = r['path']; r['path'] = r['path'].replace(HERE, NAS, 1)
    return r


def read(collection: str, as_of: str, columns=None, limit: int = 1000, offset: int = 0) -> dict:
    r = resolve(collection, as_of)
    if not r.get('path') or r.get('mode') == 'versioned_dir':
        return r
    lp = r.pop('local_path')
    if r.get('mode') == 'versioned':
        return _read_versioned(collection, r, lp, columns, limit, offset)
    if not lp.endswith('.parquet'):  # model/config/json inputs: return the text (bounded), or just the path for binaries
        try: r['text'] = open(lp, encoding='utf-8').read(200000)
        except UnicodeDecodeError: r['note'] = 'binary file: read it at path'
        return r
    f = pq.ParquetFile(lp)
    limit = max(0, min(int(limit), MAX_ROWS)); n = f.metadata.num_rows
    t = f.read(columns=columns).slice(int(offset), limit)
    r.update({'total_rows': n, 'offset': int(offset), 'returned': t.num_rows, 'columns': t.column_names,
              'rows': t.to_pandas().astype(object).where(lambda d: d.notna(), None).to_dict('records')})
    return r


def _read_versioned(collection, r, lp, columns, limit, offset):
    f = pq.ParquetFile(lp); ru = _vis.rule(collection)
    ac = ru['avail_col']; need = list(dict.fromkeys(list(ru['latest_per']) + (ac if isinstance(ac, list) else [ac]) + ([ru['period_col']] if isinstance(ru.get('period_col'), str) else [])))
    df = f.read(columns=need).to_pandas()
    idx = np.sort(_vis.visible(collection, df, r['as_of']).index.to_numpy()); del df
    limit = max(0, min(int(limit), MAX_ROWS)); sel = idx[int(offset):int(offset) + limit]
    starts = np.cumsum([0] + [f.metadata.row_group(g).num_rows for g in range(f.num_row_groups)])
    parts = []
    for g in np.unique(np.searchsorted(starts, sel, side='right') - 1):
        k = sel[(sel >= starts[g]) & (sel < starts[g + 1])] - starts[g]
        parts.append(f.read_row_group(int(g), columns=columns).take(k))
    rows = [x for t in parts for x in t.to_pandas().astype(object).where(lambda d: d.notna(), None).to_dict('records')]
    r.update({'total_rows': int(len(idx)), 'file_rows': f.metadata.num_rows, 'offset': int(offset), 'returned': len(rows),
              'columns': parts[0].column_names if parts else (columns or f.schema_arrow.names), 'rows': rows})
    return r
