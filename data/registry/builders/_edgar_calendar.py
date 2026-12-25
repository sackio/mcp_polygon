# COPY of quantum-feed crates/qf-data/pipeline/qfdata/asof/edgar_calendar.py @5badf5c61 (quantum-data owns it; these builders run without quantum-feed mounted).
# tests/test_edgar_release.py fails when the two differ: copy again, never edit here.
"""The days EDGAR is open: the one definition every stamp of a held filing uses (massive fb2552a9, 2026-12-25; plan:P20).

Closed = weekends, US federal holidays, and CLOSURES: weekdays the SEC closed by executive order, which the federal holiday
list does not have. Four builders each kept the plain federal list, so a filing held over one of those days was stamped public
on a day EDGAR released nothing (0001654954-25-014303: accepted Tue 2025-12-23 evening, stamped Wed 12-24, EDGAR reopened
Mon 12-29).

How CLOSURES was found: filings per filingDate and per acceptance day in EDGAR's bulk submissions.zip of 2026-12-25 (the 9,089
largest filer files, 10,898,552 filings, weekdays 1996-01-01..2026-12-24). These are the weekdays outside the federal list with
under 5% of the surrounding month's filings, plus 2018-12-05, 2018-12-24 and 2019-12-24, which the SEC announced as closed
(sec.gov/newsroom/whats-new) and on which 9 to 16 filings were accepted against about 1,400 a day. EDGAR still DATED held filings
on the closed day until 2019 (71 of 79 non-ownership filings accepted on the evening of 2018-12-21 carry filingDate 2018-12-24);
since 2020 it dates them the reopening day. So a filingDate can itself be a closed day: pass it through open_on_or_after.
2000-11-24 is also under 5% (7 filings with no time of day) but no closure was announced; it is left open.

A new closure is announced days ahead (sec.gov, "EDGAR will be closed"): add it here."""
import datetime as dt
from zoneinfo import ZoneInfo

ET, UTC = ZoneInfo("America/New_York"), dt.timezone.utc
CLOSURES = frozenset(dt.date.fromisoformat(d) for d in (
    "1997-12-26", "2003-12-26", "2004-06-11", "2007-01-02", "2007-12-24", "2008-12-26", "2012-12-24", "2014-12-26",
    "2018-12-05", "2018-12-24", "2019-12-24", "2020-12-24", "2024-12-24", "2025-01-09", "2025-12-24", "2025-12-26",
    "2026-12-24"))
_FED = None


def is_open(d):
    """True when EDGAR accepts and releases filings on date d."""
    global _FED
    if _FED is None:
        from pandas.tseries.holiday import USFederalHolidayCalendar
        _FED = frozenset(USFederalHolidayCalendar().holidays("1990-01-01", "2100-12-31").date)
    return d.weekday() < 5 and d not in _FED and d not in CLOSURES


def open_on_or_after(d):
    """d, or the next date EDGAR is open."""
    while not is_open(d):
        d += dt.timedelta(days=1)
    return d


def open_after(d):
    """The first date after d on which EDGAR is open."""
    return open_on_or_after(d + dt.timedelta(days=1))


def disseminated(t):
    """EDGAR public time of a filing accepted at t (UTC): t itself when accepted on an SEC business day before 17:30 ET,
    else the next SEC business day 06:00 ET (quantum-reviewer 12-07 07:57Z: after-hours / weekend / holiday acceptances
    are disseminated then). SEC business days = the days EDGAR is open."""
    et = t.astimezone(ET)
    if is_open(et.date()) and et.time() < dt.time(17, 30):
        return t
    return dt.datetime.combine(open_after(et.date()), dt.time(6, 0), ET).astimezone(UTC)


def dissemination_floor(tb):
    """No row, live or superseded, is available before EDGAR disseminated it: available_at_utc >= disseminated(knowable).
    A superseded version carries its raw acceptance as knowable and a modelled landing that can precede dissemination
    (0001854368-23-057157: accepted Fri 17:31 ET, modelled landing Fri 23:00, disseminated Mon 06:00; quantum-reviewer
    12-07 08:11Z)."""
    import pyarrow as pa
    k, a, src = tb["knowable_at_utc"].to_pylist(), tb["available_at_utc"].to_pylist(), tb["avail_source"].to_pylist()
    out = [max(ai, disseminated(ki)) if si in ("acceptance", "filed_date_eod") and ki is not None and ai is not None else ai
           for ki, ai, si in zip(k, a, src)]
    return tb.set_column(tb.schema.get_field_index("available_at_utc"), "available_at_utc",
                         pa.array(out, tb.schema.field("available_at_utc").type))


def restamp_disseminated(tb):
    """massive fb2552a9 (12-25): when CLOSURES gains a closed day, correct the published stamps in place, as fundamentals_pit
    does. A live row's knowable_at_utc is already a dissemination time, so passing it through disseminated() moves only the rows
    stamped on a day now known to be closed; available_at_utc follows (dissemination_floor). landed_utc and superseded_utc are
    untouched, so the next build finds the same stamps and lands no new version. Returns (table, live rows moved)."""
    import pyarrow as pa
    k, src = tb["knowable_at_utc"].to_pylist(), tb["avail_source"].to_pylist()
    sup = tb["superseded_utc"].to_pylist() if "superseded_utc" in tb.column_names else [None] * tb.num_rows
    new = [disseminated(ki) if si in ("acceptance", "filed_date_eod") and ki is not None and ui is None else ki
           for ki, si, ui in zip(k, src, sup)]
    f = tb.schema.field("knowable_at_utc")
    tb = tb.set_column(tb.schema.get_field_index("knowable_at_utc"), f, pa.array(new, f.type))
    return dissemination_floor(tb), sum(a != b for a, b in zip(k, new))
