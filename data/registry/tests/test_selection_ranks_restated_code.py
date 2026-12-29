"""symphony_code_rank_pit_v1: an older day restated later does not replace a newer day already seen (quantum-reviewer ed5e6de, 118 rows of 2026-12-24).
Runs the real builder (--only e) over a fixture asof dir."""
import os, subprocess, sys
import pandas as pd

BUILDER = os.path.join(os.path.dirname(__file__), '..', 'builders', 'selection_ranks_v1.py')
DAYS = ['2026-12-21', '2026-12-22', '2026-12-23', '2026-12-24', '2026-12-28']


def ns(s): return pd.Timestamp(s, tz='UTC').value


def _codes(tmp_path, rows):
    asof = tmp_path / 'asof'
    for name in ('stock_day_aggs_unadj_pit_v1', 'symphony_ticker_v1'): (asof / name).mkdir(parents=True)
    pd.DataFrame([dict(ticker='AACP', date=d, c=10.0, v=1e6, visible_at=ns(d + ' 23:40'), seq=i) for i, d in enumerate(DAYS[:4])]
                 ).to_parquet(asof / 'stock_day_aggs_unadj_pit_v1' / 'versions.parquet', index=False)
    pd.DataFrame([dict(date=d, ticker='AACP', code=c, code_d5=c, T=1.0, V=1.0, provisional=False, visible_at=ns(v), seq=i)
                  for i, (d, c, v) in enumerate(rows)]).to_parquet(asof / 'symphony_ticker_v1' / 'versions.parquet', index=False)
    pd.DataFrame({'date': DAYS, 'session_type': 'RTH', 'known_at': pd.Timestamp('2026-01-02', tz='UTC')}
                 ).to_parquet(tmp_path / 'us_equity_rth_sessions_v1.parquet', index=False)
    pd.DataFrame([dict(snap=pd.Timestamp('2026-11-30'), ticker='AACP', type='CS', fetched_at=pd.Timestamp('2026-12-01', tz='UTC'))]
                 ).to_parquet(tmp_path / 'ticker_snapshots_monthend.parquet', index=False)
    out = tmp_path / 'out'; out.mkdir()
    r = subprocess.run([sys.executable, BUILDER, '--asof', str(asof), '--refdata', str(tmp_path), '--out-dir', str(out), '--only', 'e'],
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    e = pd.read_parquet(out / 'symphony_code_rank_pit_v1.parquet')
    return {str(d.date()): (c, str(k.date())) for d, c, k in zip(e.date, e.code, e.code_date)}


FIRST = [('2026-12-21', '~U.M', '2026-12-22 04:00'), ('2026-12-22', '~U.H', '2026-12-23 04:00')]


def test_an_older_day_restated_later_does_not_replace_a_newer_day(tmp_path):
    got = _codes(tmp_path, FIRST + [('2026-12-21', '~F.H', '2026-12-24 04:00')])
    assert got['2026-12-22'] == ('~U.M', '2026-12-21') and got['2026-12-23'] == ('~U.H', '2026-12-22')
    assert got['2026-12-24'] == ('~U.H', '2026-12-22')
    assert got['2026-12-28'] == ('~U.H', '2026-12-22')


def test_control_a_restatement_of_the_newest_day_applies(tmp_path):
    got = _codes(tmp_path, FIRST + [('2026-12-22', '~F.H', '2026-12-24 04:00')])
    assert got['2026-12-23'] == ('~U.H', '2026-12-22') and got['2026-12-24'] == ('~F.H', '2026-12-22')


def test_control_a_newer_day_applies(tmp_path):
    got = _codes(tmp_path, FIRST + [('2026-12-23', '~D.H', '2026-12-24 04:00')])
    assert got['2026-12-24'] == ('~D.H', '2026-12-23')
