"""dividends_all: late listings come in, changed amounts are replaced, a short pull writes nothing."""
import os, sys, tempfile
import pandas as pd, pytest
H = os.path.dirname(os.path.abspath(__file__)); D = tempfile.mkdtemp(); os.environ['REFDATA_DIR'] = D
sys.path.insert(0, os.path.join(os.path.dirname(H), 'tools'))
import dividends_late as G
W = G.writer(); F = D + '/dividends_all.parquet'


def row(i, ex, amt): return {'id': i, 'ticker': 'T' + i, 'ex_dividend_date': ex, 'cash_amount': amt, 'pay_date': None}


class C:
    def __init__(s, rows): s.rows = rows; s.params = []
    def get(s, url, params=None):
        s.params.append(params); r = s.rows
        return type('R', (), {'status_code': 200, 'raise_for_status': lambda _: None, 'json': lambda _: {'results': r}})()


def held(): return {r['id']: (r['ex_dividend_date'], r['cash_amount']) for r in pd.read_parquet(F).to_dict('records')}


def test_late_and_changed():
    old = [row('a', '2026-08-01', 1.0)] + [row(f'b{i}', '2026-11-12', 1.0) for i in range(40)]
    pd.DataFrame(old).to_parquet(F, index=False)
    new = [row(f'b{i}', '2026-11-12', 2.0 if i == 0 else 1.0) for i in range(40)] + [row('late', '2026-11-12', 3.0)]
    c = C(new); W._dividends(c, '2026-10-01')
    assert c.params[0]['ex_dividend_date.gte'] == '2026-10-01'
    h = held(); assert len(h) == 42 and h['a'] == ('2026-08-01', 1.0) and h['b0'][1] == 2.0 and h['late'][1] == 3.0
    for bad in (new[:20], []):
        with pytest.raises(RuntimeError): W._dividends(C(bad), '2026-10-01')
        assert held() == h


def test_default_window():
    c = C([row('z', '2026-12-29', 1.0)]); pd.DataFrame([row('z', '2026-12-29', 1.0)]).to_parquet(F, index=False)
    W._dividends(c); d = pd.Timestamp.now('America/New_York').date() - pd.Timedelta(days=120)
    assert c.params[0]['ex_dividend_date.gte'] == str(d)
