# COPY of quantum-feed crates/qf-data/pipeline/qfdata/asof/edgar_calendar.py @27478faca (quantum-data owns it; these builders run without quantum-feed mounted).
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
