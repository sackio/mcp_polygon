"""store_pit: vendor params -> qf-store window at the run's clock, vendor-shaped rows, refusals passed through (no as-of logic here)."""
import sys, types, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pyarrow as pa
import store_pit as S

CLOCK = 1_797_000_000 * 10**9
SEEN = []


def fake(meta, table):
    def _f(req):
        SEEN.append(req)
        return meta, table
    return _f


def call(path, q):
    return S.serve(types.SimpleNamespace(path=path, clock_ns=CLOCK), q)


def test_news_regroups_exploded_tickers_and_filters(monkeypatch):
    t = pa.table({'article_id': ['1', '1', '2'], 'ticker': ['AAPL', 'MSFT', 'TSLA'], 'published_at': ['2026-12-09T14:00:00Z'] * 3,
                  'title': ['a', 'a', 'b'], 'teaser': [None] * 3, 'channels': [None] * 3, 'tags': [None] * 3,
                  'event_time': [1, 1, 1], 'available_at': [1, 1, 1], 'part': ['snapshot'] * 3})
    monkeypatch.setattr(S, '_store', fake({'refused': None}, t))
    st, b, h = call('/benzinga/v2/news', 'tickers=MSFT&published.gte=2026-12-09')
    assert st == 200 and [r['benzinga_id'] for r in b['results']] == ['1'] and b['results'][0]['tickers'] == ['AAPL', 'MSFT']
    req = SEEN[-1]
    assert req['mode'] == 'point' and req['as_of_ns'] == CLOCK and req['window'][1] <= CLOCK + 1   # never past the clock


def test_no_bound_defaults_to_days_before_clock_and_drops_internal_columns(monkeypatch):
    t = pa.table({'benzinga_id': ['x'], 'ticker': ['AAPL'], 'date': ['2026-12-09'], 'rating': ['Buy'], 'row_hash': ['h'],
                  'landed_at': [1], 'event_time': [1], 'available_at': [1], 'revisable_until': [None], 'part': ['snapshot']})
    monkeypatch.setattr(S, '_store', fake({'refused': None}, t))
    st, b, _ = call('/benzinga/v1/ratings', '')
    assert st == 200 and set(b['results'][0]) == {'benzinga_id', 'ticker', 'date', 'rating'}
    assert SEEN[-1]['window'] == [CLOCK - 30 * S.DAY, CLOCK + 1]


def test_store_refusal_is_passed_through(monkeypatch):
    monkeypatch.setattr(S, '_store', fake({'refused': {'code': 'before_pit_from', 'rule': 12}}, None))
    st, b, _ = call('/fed/v1/treasury-yields', 'date=1950-01-03')
    assert st == 422 and b['refused'] == 'store_refused' and b['store_refusal']['code'] == 'before_pit_from'


def test_bad_query():
    st, b, _ = call('/benzinga/v1/guidance', 'limit=0')
    assert st == 400 and b['refused'] == 'bad_query'
