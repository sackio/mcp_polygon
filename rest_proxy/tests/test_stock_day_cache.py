"""stock_aggs._pf: the year file's bytes are held in memory keyed on (mtime, size), so the door stops re-reading
stock_day_aggs_unadj_pit_v1/<Y>.parquet from NAS on every request (system 12-10 18:36Z: ~57 MB/s of NFS reads)."""
import builtins, datetime as dt, os, shutil, sys, tempfile, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import stock_aggs as S
import pyarrow.parquet as pq

SRC = f'{S.DAY}/2026.parquet'
CLOCK = int(dt.datetime(2026, 12, 9, 20, 0, tzinfo=S.ET).timestamp()) * 10 ** 9
LO, HI = dt.date(2026, 12, 1), dt.date(2026, 12, 9)


def _uncached(tickers):
    real = S._pf
    S._pf = lambda fp: pq.ParquetFile(fp)
    try:
        return sorted(S._day_rows(CLOCK, tickers, LO, HI))
    finally:
        S._pf = real


def _opens(fn):
    n = [0]; real = builtins.open
    def counting(f, *a, **k):
        if str(f).endswith('.parquet'):
            n[0] += 1
        return real(f, *a, **k)
    builtins.open = counting
    try:
        fn()
    finally:
        builtins.open = real
    return n[0]


def test_same_rows_ticker_and_grouped():
    S._BYTES.clear()
    for tk in ({'AAPL', 'SPY'}, None):
        a = _uncached(tk)
        assert a and sorted(S._day_rows(CLOCK, tk, LO, HI)) == a


def test_hit_does_not_reread_and_mtime_invalidates():
    d = tempfile.mkdtemp(dir='/tmp'); fp = f'{d}/2026.parquet'
    try:
        shutil.copyfile(SRC, fp); S._BYTES.clear()
        assert _opens(lambda: S._pf(fp)) == 1
        assert _opens(lambda: S._pf(fp)) == 0          # hit: no file read
        os.utime(fp, ns=(time.time_ns(), time.time_ns() + 10 ** 9))
        assert _opens(lambda: S._pf(fp)) == 1          # mtime changed: re-read
        assert S._pf(fp).metadata.num_rows == pq.ParquetFile(SRC).metadata.num_rows
    finally:
        shutil.rmtree(d); S._BYTES.clear()


def test_bounded():
    S._BYTES.clear(); d = tempfile.mkdtemp(dir='/tmp')
    try:
        for y in range(3):
            p = f'{d}/{y}.parquet'; shutil.copyfile(SRC, p); S._pf(p)
        assert len(S._BYTES) == S._BYTES_MAX == 2 and f'{d}/0.parquet' not in S._BYTES
    finally:
        shutil.rmtree(d); S._BYTES.clear()
