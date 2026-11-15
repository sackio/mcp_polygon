"""As-of reads of registered refdata collections (Ben #alpaca 2026-11-15: centralise point-in-time inputs for replays).
Snapshots are written by data/registry/snapshot_inplace.py (single writer); the rule lives in data/registry/asof.py and is
imported, never re-implemented. Inside the container the repo is /app; paths returned to callers are the fleet (NAS) paths."""
import os, sys
import pyarrow.parquet as pq
NAS = '/mnt/nas/data/code/forks/mcp_polygon/'
HERE = '/app/' if os.path.isdir('/app/data/registry') else NAS
sys.path.insert(0, HERE + 'data/registry')
import asof as _asof  # noqa: E402
ROOT = HERE + 'data/refdata/_snapshots/'
MAX_ROWS = 20000


def resolve(collection: str, as_of: str) -> dict:
    r = _asof.resolve(collection, as_of, root=ROOT)
    if r.get('path'):
        r['local_path'] = r['path']; r['path'] = r['path'].replace(HERE, NAS, 1)
    return r


def read(collection: str, as_of: str, columns=None, limit: int = 1000, offset: int = 0) -> dict:
    r = resolve(collection, as_of)
    if not r.get('path'):
        return r
    lp = r.pop('local_path')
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
