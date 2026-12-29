"""earnings_overnight_rank_pit_v1: a moved earnings date drops off its old day (massive 663c57a4, navigator 71608728).

earnings_calendar_pit_v1 keys on (ticker, report_date), so a moved date is a new row beside the old one. CAG had 2026-12-18 bmo
(seen 11-27) and then 2027-01-06 (seen 12-16, 19 d past D): the old builder filtered to report_date within 10 d of D BEFORE the
newest-row pick, so the stale 12-18 row won and CAG was listed. Runs the real builder (--only b) over a fixture asof dir."""
import json, os, subprocess, sys
import pandas as pd
import pytest

BUILDER = os.path.join(os.path.dirname(__file__), '..', 'builders', 'selection_ranks_v1.py')


def ns(s): return pd.Timestamp(s, tz='UTC').value


def _store(root, name, df):
    d = root / name; d.mkdir(parents=True)
    df.to_parquet(d / 'versions.parquet', index=False)


def _build(tmp_path, cal_rows, built='2026-12-19T12:20:00Z', day='2026-12-18'):
    asof = tmp_path / 'asof'
    bars = pd.DataFrame([dict(ticker=t, date=d, c=10.0, v=v, visible_at=ns(d + ' 23:40'), seq=i)
                         for i, (t, d, v) in enumerate([('CAG', '2026-12-17', 1e6), ('XYZ', '2026-12-17', 2e6),
                                                       ('CAG', '2026-12-18', 1e6), ('XYZ', '2026-12-18', 2e6)])])
    _store(asof, 'stock_day_aggs_unadj_pit_v1', bars)
    cal = pd.DataFrame([dict(ticker=t, report_date=pd.Timestamp(rd), session='bmo', time='07:00:00', visible_at=ns(seen), seq=i)
                        for i, (t, rd, seen) in enumerate(cal_rows)])
    _store(asof, 'earnings_calendar_pit_v1', cal)
    (asof / 'earnings_calendar_pit_v1' / 'frontier.json').write_text(json.dumps({'built_utc': built}))
    ses = pd.DataFrame([('2026-12-17', 'RTH'), ('2026-12-18', 'RTH'), ('2026-12-21', 'RTH'), ('2026-12-22', 'RTH')], columns=['date', 'session_type'])
    ses.assign(known_at=pd.Timestamp('2026-01-02', tz='UTC')).to_parquet(tmp_path / 'us_equity_rth_sessions_v1.parquet', index=False)
    out = tmp_path / 'out'; out.mkdir()
    r = subprocess.run([sys.executable, BUILDER, '--asof', str(asof), '--refdata', str(tmp_path), '--out-dir', str(out),
                        '--only', 'b'], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    e = pd.read_parquet(out / 'earnings_overnight_rank_pit_v1.parquet')
    return set(e[e.date == pd.Timestamp(day)].ticker)


def test_a_moved_date_drops_off_its_old_day(tmp_path):
    listed = _build(tmp_path, [('CAG', '2026-12-18', '2026-11-27 12:55'), ('CAG', '2027-01-06', '2026-12-16 11:45'),
                               ('XYZ', '2026-12-18', '2026-12-01 12:00')])
    assert listed == {'XYZ'}


def test_control_a_move_seen_after_the_cut_does_not_apply(tmp_path):
    # the 01-06 row is seen 12-18 15:00Z, after the 12-18 09:30 ET cut: at the open CAG was still scheduled for 12-18
    listed = _build(tmp_path, [('CAG', '2026-12-18', '2026-11-27 12:55'), ('CAG', '2027-01-06', '2026-12-18 15:00'),
                               ('XYZ', '2026-12-18', '2026-12-01 12:00')])
    assert listed == {'CAG', 'XYZ'}


def test_control_the_previous_quarter_does_not_supersede(tmp_path):
    # last quarter's release (09-30, seen later than nothing) and next quarter's projection 03-20 (92 d out) leave 12-18 alone
    listed = _build(tmp_path, [('CAG', '2026-09-30', '2026-09-30 11:31'), ('CAG', '2026-12-18', '2026-11-27 12:55'),
                               ('CAG', '2027-03-20', '2026-12-17 12:00'), ('XYZ', '2026-12-18', '2026-12-01 12:00')])
    assert listed == {'CAG', 'XYZ'}


NEXT = [('CAG', '2026-12-21', '2026-12-01 12:00'), ('XYZ', '2026-12-18', '2026-12-01 12:00')]


def test_the_coming_session_is_listed_before_its_own_bars(tmp_path):
    # bars end Fri 12-18; the calendar stored Mon 12-21 07:20 ET lists Mon's releases (12-28: no list was ever ready for an open)
    assert _build(tmp_path, NEXT, built='2026-12-21T12:20:00Z', day='2026-12-21') == {'CAG'}


@pytest.mark.parametrize('built', ['2026-12-21T02:00:00Z', '2026-12-22T12:20:00Z'])
def test_control_the_coming_session_waits_for_its_own_calendar(tmp_path, built):
    # built Sunday night ET (Monday's capture still to come), or a day late with Monday's bars missing: Monday is not written
    assert _build(tmp_path, NEXT, built=built, day='2026-12-21') == set()
