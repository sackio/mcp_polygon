"""A re-dated Benzinga article keeps its first time, in the writer and in the guard job."""
import ast, os, sys, tempfile
import pandas as pd, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq
H = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(H)
sys.path.insert(0, os.path.join(R, 'tools'))
import news_first_times as G
C = ['ticker', 'published_at', 'article_id']; D = 86_400_000; T0 = 1_798_000_000_000


def tab(rows): return pa.Table.from_pandas(pd.DataFrame(rows, columns=C), preserve_index=False)
def rows(p): return [tuple(r.values()) for r in pq.read_table(p).to_pylist()]


def test_guard():
    d = tempfile.mkdtemp(); f, k = d + '/f.parquet', d + '/k.parquet'
    a = [('A', T0 - 90 * D, '1'), ('A', T0, '2'), ('B', T0, '2'), ('A', T0 + 5, '3')]
    pq.write_table(tab(a), f)
    assert G.run(f, k) == 0 and rows(f) == a
    pq.write_table(tab([a[0], a[3], ('A', T0 + 9, '2'), ('B', T0 + 9, '2'), ('C', T0 + 9, '2'), ('A', T0 + 10, '4')]), f)
    assert G.run(f, k) == 2
    assert sorted(rows(f)) == sorted(a + [('C', T0 + 9, '2'), ('A', T0 + 10, '4')])
    assert [r[1] for r in rows(f)] == sorted(r[1] for r in rows(f))
    m = os.stat(f).st_mtime_ns
    assert G.run(f, k) == 0 and os.stat(f).st_mtime_ns == m


def test_writer():
    src = open(os.path.join(R, '../../src/mcp_massive/refdata_refresh.py')).read()
    fn = [n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name == '_keep_first_times']
    ns = {'pd': pd, 'pq': pq, 'pc': pc, 'pa': pa}
    exec(compile(ast.Module(fn, []), 'w', 'exec'), ns)
    f = tempfile.mkdtemp() + '/f.parquet'; pq.write_table(tab([('A', T0, '2'), ('A', T0, '3')]), f)
    out = ns['_keep_first_times'](pd.DataFrame([('A', T0 + 9, '2'), ('B', T0 + 9, '2'), ('A', T0 + 10, '4')], columns=C), f)
    assert out.published_at.tolist() == [T0, T0 + 9, T0 + 10]
    assert '_keep_first_times(pd.DataFrame(rows' in src
