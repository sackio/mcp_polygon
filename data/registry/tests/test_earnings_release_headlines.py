"""earnings_release_first_time: a headline already published stays, and titles with one published_at have a fixed order (quantum-data a50f73c5,
12-29: 9 releases changed title between runs and the store refused earnings_release_arrivals_v1)."""
import itertools, os, sys
import pandas as pd, pyarrow as pa, pyarrow.parquet as pq

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'builders'))
import earnings_release_first_time as F

T = pd.Timestamp('2026-11-17 11:00:03', tz='UTC')
RESULT, GUIDE = 'Home Depot Q3 Adj. EPS $3.86 Beats $3.84 Estimate', 'Home Depot Narrows FY2026 GAAP EPS Guidance from $14.23-$14.80'


def _pick(tmp_path, monkeypatch, titles):
    pd.DataFrame({'ticker': ['HD'], 'name': ['Home Depot, Inc.']}).to_parquet(tmp_path / 'cik_ticker_map.parquet')
    pq.write_table(pa.Table.from_pandas(pd.DataFrame({'published_at': [T] * len(titles), 'title': titles, 'tickers': [['HD']] * len(titles), 'channels': ['x'] * len(titles)})),
                   tmp_path / 'benzinga_news_headlines_v2.parquet')
    monkeypatch.setattr(F, 'D', str(tmp_path) + '/')
    return F.benzinga().bz_title.tolist()


def test_titles_with_one_time_give_the_same_pick_in_any_order(tmp_path, monkeypatch):
    t = [GUIDE, RESULT, RESULT.replace('Home Depot', 'Home Depot&#39;s'), 'Home Depot Reports Q3 Results']
    picks = {tuple(_pick(tmp_path, monkeypatch, list(p))) for p in itertools.permutations(t)}
    assert picks == {(RESULT,)}


def _bz(title, at=T): return pd.DataFrame({'ticker': ['HD'], 'report_date': ['2026-11-17'], 'bz_first_at': [at], 'bz_title': [title]})


def test_a_published_headline_stays():
    assert F.keep_published(_bz(GUIDE), _bz(RESULT), 'bz').bz_title.tolist() == [RESULT]


def test_control_an_earlier_headline_or_a_new_release_is_taken():
    assert F.keep_published(_bz(GUIDE, T - pd.Timedelta(minutes=1)), _bz(RESULT), 'bz').bz_title.tolist() == [GUIDE]
    assert F.keep_published(_bz(GUIDE), _bz(RESULT).assign(ticker='LOW'), 'bz').bz_title.tolist() == [GUIDE]


def test_the_wire_fields_are_kept_as_before():
    w = pd.DataFrame({'ticker': ['HD'], 'report_date': ['2026-11-17'], 'wire_first_at': [T], 'wire_first_seen_at': [T + pd.Timedelta(seconds=9)], 'wire_source': ['b'], 'wire_title': ['y']})
    old = w.assign(wire_first_seen_at=T + pd.Timedelta(seconds=2), wire_source='a', wire_title='x', bz_title='z')
    r = F.keep_published(w, old).iloc[0]
    assert (r.wire_first_seen_at, r.wire_source, r.wire_title) == (T + pd.Timedelta(seconds=2), 'a', 'x')
