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
    """Catalog entry for a versioned single-file dataset (latest_per + avail_col), else None (quantum-data 11-25: rest_pit stores)."""
    try:
        e = _vis._entry(collection); r = _vis.rule(collection)
    except Exception:
        return None
    p = e.get('path')
    if r.get('latest_per') and r.get('avail_col') and isinstance(p, str) and p.endswith('.parquet') and os.path.isfile(p):
        return p, r
    return None


def resolve(collection: str, as_of: str) -> dict:
    r = _asof.resolve(collection, as_of, root=ROOT)
    if not r.get('path') and str(r.get('reason', '')).startswith('not snapshotted'):
        v = _versioned(collection)
        if v:   # versioned file: every version carries its own availability; rows come from visible(), not a snapshot
            T = _asof._ts(as_of)
            return {'collection': collection, 'as_of': T.isoformat(), 'path': v[0], 'local_path': v[0], 'mode': 'versioned',
                    'rule': f"newest row per {v[1]['latest_per']} with visible_at <= as_of (avail_col {v[1]['avail_col']}, cadence {v[1]['asof_cadence']})",
                    'duckdb_where': _vis.visible_sql(collection, T)['where']}
    if r.get('path'):
        r['local_path'] = r['path']; r['path'] = r['path'].replace(HERE, NAS, 1)
    return r


def read(collection: str, as_of: str, columns=None, limit: int = 1000, offset: int = 0) -> dict:
    r = resolve(collection, as_of)
    if not r.get('path'):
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
