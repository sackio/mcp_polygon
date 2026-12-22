"""p13a counts (quantum-data 153adaff sic10 logic): tickers with first-version c*v > $1M on date D, LEFT JOIN cik_ticker_monthend_pit_v1 at the
newest snap <= the month-end before D. Missing = no row (or cik null). Live file vs staging file."""
import pandas as pd, pyarrow.dataset as ds, pyarrow.compute as pc
LIVE = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/cik_ticker_monthend_pit_v1.parquet'
NEW = '/mnt/nas/data/code/forks/mcp_polygon/data/registry/gens/stage-ck/out/cik_ticker_monthend_pit_v1.parquet'
DATES = ['2016-01-04', '2020-01-02', '2024-01-02', '2026-12-01']
b = ds.dataset('/mnt/db/quantum/qf-data/asof/stock_day_aggs_unadj_pit_v1/versions.parquet')
b = b.to_table(columns=['ticker', 'date', 'version', 'c', 'v'], filter=pc.field('date').isin(DATES)).to_pandas()
b = b.sort_values('version').drop_duplicates(['ticker', 'date'])
b = b[b.c * b.v > 1e6]
for lab, f in [('live', LIVE), ('new', NEW)]:
    m = pd.read_parquet(f, columns=['snap', 'ticker', 'cik', 'available_basis']); m['snap'] = pd.to_datetime(m.snap)
    for D in DATES:
        me = (pd.Timestamp(D).to_period('M') - 1).to_timestamp('M')
        s = m[m.snap <= me].snap.max(); t = b[b.date == D].ticker
        have = set(m[(m.snap == s) & m.cik.notna()].ticker)
        miss = sorted(set(t) - have)
        print(lab, D, 'snap', s.date(), 'missing', len(miss), 'of', t.nunique(), miss[:8], flush=True)
    g = m[(m.ticker == 'GOOGL') & (m.snap >= '2014-03-01') & (m.snap <= '2016-11-30')]
    print(lab, 'GOOGL rows 2014-03..2016-11:', g.sort_values('snap').assign(snap=lambda x: x.snap.dt.date).to_string(index=False), flush=True)
