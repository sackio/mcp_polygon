"""benzinga_news_ticker_ts: an (article_id, ticker) keeps the published_at it was first stored with.

The writer (src/mcp_massive/refdata_refresh.py, 06:30 and 17:10 ET) runs inside the shared MCP container. Its own
fix (_keep_first_times) starts at that container's next restart; until then this job runs ten minutes after each
write and puts back any time the vendor changed. After that restart, drop the jobs.tsv line and this file.
First times of the last 20 days are kept in .cache/news_first_times.parquet.
  news_first_times.py [file ...]   default: the live refdata file"""
import os, sys
import pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
FILE = os.path.join(ROOT, 'data/refdata/benzinga_news_ticker_ts.parquet')
KEEP = os.path.join(ROOT, '.cache/news_first_times.parquet')
COLS = ['ticker', 'published_at', 'article_id']
DAYS = 20 * 86_400_000


def _write(t, path):
    tmp = path + '.nft.tmp'
    pq.write_table(t, tmp, compression='zstd'); os.chmod(tmp, 0o644); os.replace(tmp, path)


def run(path=FILE, keep=KEEP):
    """-> rows put back. Never adds or removes a row of the file."""
    st = os.stat(path)
    t = pq.read_table(path)
    if t.schema.names != COLS:
        raise SystemExit(f'{path}: columns {t.schema.names}, expected {COLS}')
    top = pc.max(t['published_at']).as_py()
    first = {}
    if os.path.exists(keep):
        k = pq.read_table(keep)
        first = {(a, x): p for x, p, a in zip(*(k[c].to_pylist() for c in COLS))}
    ids = pa.array(sorted({a for a, _ in first}), pa.string())
    look = pc.or_(pc.greater_equal(t['published_at'], top - DAYS), pc.is_in(t['article_id'], value_set=ids))
    at = pc.indices_nonzero(look).to_pylist()
    r = t.filter(look)
    new, n = {}, {}
    for i, x, p, a in zip(at, *(r[c].to_pylist() for c in COLS)):
        f = first.get((a, x), p)
        new[(a, x)] = f
        if f != p:
            n[i] = f
            print(f'{a} {x}: {p} -> {f}')
    if n:
        v = t['published_at'].to_numpy().copy()
        for i, f in n.items():
            v[i] = f
        out = t.set_column(1, t.schema.field('published_at'), pa.array(v, pa.int64()))
        out = out.take(pc.sort_indices(out, sort_keys=[('published_at', 'ascending')]))
        if os.stat(path).st_mtime_ns != st.st_mtime_ns:
            raise SystemExit('the file was rewritten while this ran; the next run repairs it')
        _write(out, path)
    rows = [(x, p, a) for (a, x), p in new.items() if p >= top - DAYS]
    _write(pa.table([pa.array(c, y) for c, y in zip(zip(*rows), (pa.string(), pa.int64(), pa.string()))], names=COLS), keep)
    return len(n)


if __name__ == '__main__':
    for f in sys.argv[1:] or [FILE]:
        print(f'news_first_times: {run(f)} rows put back in {os.path.basename(f)}')
