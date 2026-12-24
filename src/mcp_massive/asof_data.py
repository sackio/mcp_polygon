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


def _pd(t):
    """Arrow table -> pandas with every named column a column. A pandas-written file keeps its key as the index in the file's
    metadata (symphony_market_core_v1 `date`, quantum-data 12-17); to_pandas() restored it as the index and the rows dropped it."""
    d = t.to_pandas()
    return d.reset_index() if any(n is not None for n in d.index.names) else d
STORE_URL = os.environ.get('MASSIVE_STORE_URL', 'http://192.168.1.42:30791')   # store-data NodePort (svc qf-store-external)


def _store_visible(collection, t, columns=None, filters=None, limit=1000, offset=0):
    """A dataset that is in registry_v0.json but not catalog.json: ask store-data (point mode at t), the one store that
    serves every registered dataset with its own visibility rule. filters map to store keys {col: [vals]}."""
    import json, urllib.request, urllib.error, pyarrow.ipc as ipc
    T = _asof._ts(t)
    req = {'store': collection, 'as_of_ns': int(T.timestamp() * 1e6) * 1000}
    if filters: req['keys'] = {c: (list(v) if isinstance(v, (list, tuple)) else [v]) for c, v in filters.items()}
    rq = urllib.request.Request(STORE_URL + '/req', json.dumps(req, default=str).encode(), {'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(rq, timeout=120) as resp:
            meta = json.loads(resp.headers.get('X-QF-Meta') or '{}'); body = resp.read()
    except urllib.error.HTTPError as x:
        return {'collection': collection, 'error': f'store-data {x.code}: {x.read()[:500].decode(errors="replace")}'}
    if meta.get('refused'):
        return {'collection': collection, 'as_of': T.isoformat(), 'mode': 'store_data', 'refused': meta['refused']}
    d = _pd(ipc.open_stream(body).read_all()) if body else None
    if d is not None and columns: d = d[[c for c in columns if c in d.columns]]   # store keys/stamps always come back; project here
    n = 0 if d is None else len(d)
    limit = max(0, min(int(limit), MAX_ROWS)); s = d.iloc[int(offset):int(offset) + limit] if n else None
    return {'collection': collection, 'as_of': T.isoformat(), 'mode': 'store_data', 'source': STORE_URL + '/req',
            'frontier': meta.get('frontier'), 'total_rows': n, 'offset': int(offset), 'returned': 0 if s is None else len(s),
            'columns': [] if d is None else list(d.columns),
            'rows': [] if s is None else s.astype(object).where(lambda x: x.notna(), None).to_dict('records')}


ROOT = os.path.join(os.environ.get('MASSIVE_SNAPSHOTS') or HERE + 'data/refdata/_snapshots', '')   # system bb1f68e3: /mnt/nas/massive-snapshots in the NAS view
MAX_ROWS = 20000
FLEET_SNAP = NAS + 'data/refdata/_snapshots/'


def fleet_path(p):
    return FLEET_SNAP + p[len(ROOT):] if p.startswith(ROOT) else p.replace(HERE, NAS, 1)


def local_path(p):
    return ROOT + p[len(FLEET_SNAP):] if p.startswith(FLEET_SNAP) else p.replace(NAS, HERE, 1)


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
    return (f"SELECT {s.get('select', '*')} FROM read_parquet('{src}') WHERE {s['where']} "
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
        r['local_path'] = r['path']; r['path'] = fleet_path(r['path'])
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
              'rows': _pd(t).astype(object).where(lambda d: d.notna(), None).to_dict('records')})
    return r


def _read_versioned(collection, r, lp, columns, limit, offset):
    f = pq.ParquetFile(lp); ru = _vis.rule(collection)
    have = set(f.schema_arrow.names); need = [c for c in _rule_cols(collection, _vis._entry(collection), ru) if c in have]   # superseded_utc / retracted_utc too, or ended rows are served
    df = _pd(f.read(columns=need))
    idx = np.sort(_vis.visible(collection, df, r['as_of']).index.to_numpy()); del df
    limit = max(0, min(int(limit), MAX_ROWS)); sel = idx[int(offset):int(offset) + limit]
    starts = np.cumsum([0] + [f.metadata.row_group(g).num_rows for g in range(f.num_row_groups)])
    parts = []
    for g in np.unique(np.searchsorted(starts, sel, side='right') - 1):
        k = sel[(sel >= starts[g]) & (sel < starts[g + 1])] - starts[g]
        parts.append(f.read_row_group(int(g), columns=columns).take(k))
    rows = [x for t in parts for x in _pd(t).astype(object).where(lambda d: d.notna(), None).to_dict('records')]
    for x in rows:
        if x.get('superseded_utc') is not None: x['superseded_utc'] = None   # rows left end after as_of: not known then (quantum-reviewer 3ed775c)
    r.update({'total_rows': int(len(idx)), 'file_rows': f.metadata.num_rows, 'offset': int(offset), 'returned': len(rows),
              'columns': parts[0].column_names if parts else (columns or f.schema_arrow.names), 'rows': rows})
    return r


def _rule_cols(collection, e, r):
    """Columns visible.visible() reads for this dataset's rule (availability, period, versions, retraction, conflicts,
    look-ahead nulling, per-field availability, long format). Projected reads must carry them or the rule mis-applies."""
    out = []
    for k in ('avail_col', 'period_col'):
        v = r.get(k); out += v if isinstance(v, list) else [v] if isinstance(v, str) else []
    out += list(r.get('latest_per') or [])
    fb = r.get('avail_fallback') or {}
    out += [fb.get('col')] + [(fb.get('match') or {}).get('col')]
    out += ['superseded_utc', 'retracted_utc']
    cf = e.get('conflict') or {}
    out += list(cf.get('key') or []) + [cf.get('field'), cf.get('order', 'version')]
    uf = e.get('unsafe_fields') or {}
    out += [uf.get('col')] if isinstance(uf, dict) else []
    out += list((r.get('field_avail') or {}).values())
    lf = r.get('long_format') or {}
    out += [lf.get('field'), lf.get('value')]
    return [c for c in dict.fromkeys(out) if c]


def read_visible(collection: str, t: str, columns=None, filters=None, limit: int = 1000, offset: int = 0) -> dict:
    """Rows of the LIVE file of `collection` that the registry row rule makes visible at sim time t: visible.visible(name,
    df, t), the same function load() applies (thread-quantum-lab-5, massive/p7h). Not a snapshot: versioned / append-only
    files keep every row's own availability, so this is exact for row-rule datasets. filters {col: value | [values]} are
    pushed into the parquet read; on a versioned or conflict-keyed dataset only key columns may be filtered, since
    filtering on a value column would hide newer versions and serve an older one."""
    try:
        e = _vis._entry(collection)
    except KeyError:   # registry-only dataset (symphony_market_core_v1: versions store, quantum-data pv7): store-data applies the rule
        return _store_visible(collection, t, columns, filters, limit, offset)
    r = _vis.rule(collection)
    p = e.get('path')
    if not (isinstance(p, str) and p.endswith('.parquet')):
        return {'collection': collection, 'path': p, 'error': 'not a single parquet file: use load() or resolve_dataset_asof'}
    lp = local_path(p)
    if not os.path.isfile(lp):
        return {'collection': collection, 'path': p, 'error': 'file not found'}
    f = pq.ParquetFile(lp); names = f.schema_arrow.names
    keys = list(r.get('latest_per') or []) + list((e.get('conflict') or {}).get('key') or [])
    fl = None
    if filters:
        bad = [c for c in filters if c not in names or (keys and c not in keys)]
        if bad:
            return {'collection': collection, 'error': f'filter columns not allowed: {bad} (allowed: {keys or names})'}
        import pyarrow as pa
        sch = f.schema_arrow; fl = []
        for c, v in filters.items():   # cast to the column's type, so '2026-11-19' filters a timestamp/date column
            vals = list(v) if isinstance(v, (list, tuple)) else [v]
            try: vals = pa.array(vals).cast(sch.field(c).type).to_pylist()
            except Exception as x: return {'collection': collection, 'error': f'filter {c}: cannot cast {vals!r} to {sch.field(c).type}: {x}'}
            fl.append((c, 'in', vals))
    want = [c for c in (columns or names) if c in names]
    read_cols = list(dict.fromkeys(want + [c for c in _rule_cols(collection, e, r) if c in names]))
    df = _pd(pq.read_table(lp, columns=read_cols, filters=fl))
    T = _asof._ts(t)
    v = _vis.visible(collection, df, T); file_rows = len(df); del df
    keep = [c for c in want if c in v.columns] if columns else list(v.columns)
    limit = max(0, min(int(limit), MAX_ROWS)); s = v[keep].iloc[int(offset):int(offset) + limit]
    out = {'collection': collection, 'as_of': T.isoformat(), 'path': p, 'mode': 'live_rule',
           'rule': {k: x for k, x in r.items() if x is not None}, 'rows_read': file_rows, 'total_rows': int(len(v)),
           'offset': int(offset), 'returned': int(len(s)), 'columns': keep,
           'rows': s.astype(object).where(lambda d: d.notna(), None).to_dict('records')}
    for k in ('nulled_by_rule', 'conflicts', 'licence'):
        if v.attrs.get(k): out[k] = v.attrs[k]
    return out
