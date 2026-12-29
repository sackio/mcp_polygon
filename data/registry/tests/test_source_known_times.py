#!/usr/bin/env python3
"""When a row of source massive becomes readable: real sources/massive.json, real store_source.answer, a stub vendor. Each case: shown at its
time, hidden one second before, with the vendor honoring the bound we send and with it ignoring the bound. plan:P20 12-23:
splits   00:00 ET on the execution date (quantum-navigator 0c52c4ef: the engine applies splits at midnight; 04:00 is wrong)
grouped  the day's bars at 17:17 ET, 24:00 UTC + 60 s for forex/crypto (quantum-data a926b33c: `t` is not the time the bar is final)
ipos     the end of last_updated's day (quantum-navigator 3be1f1b1: a row is the latest state; of 6,516 rows none was updated before it listed)
ratings, earnings (Benzinga): last_updated (rows are restated: NVDA's 2023-11 EPS is split-adjusted); guidance: date + time
Then DEMOS: quantum-data's audit 9c077c53, each request that got a later fact through: the caller's `n` on indicators, a page link
(`cursor`) on tickers and option contracts, and the fields a dated row still fills with today's value.
Run: python3 data/registry/tests/test_source_known_times.py"""
import json, os, sys, urllib.parse
from datetime import datetime, timedelta
SRC = os.environ.get('SOURCES_DIR') or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'sources')
os.environ['QF_SOURCES'] = SRC
sys.path.insert(0, os.environ.get('QF_PIPELINE', '/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline'))
from qfdata.asof import store_source as V
sp = lambda d: {'id': d, 'ticker': 'NVDA', 'execution_date': d, 'split_from': 1, 'split_to': 10}
G = '/v2/aggs/grouped/locale/'; IPO = {'ticker': 'RDDT', 'announced_date': '2024-02-22', 'listing_date': '2024-03-21', 'final_issue_price': 34, 'last_updated': '2024-12-02'}
BZ = {'ticker': 'NVDA', 'date': '2023-11-21', 'time': '16:20:00'}
CASES = [(p, {}, sp(d), 'execution_date', t) for p in ('/v3/reference/splits', '/stocks/v1/splits')
         for d, t in (('2024-06-10', '2024-06-10T00:00:00-04:00'), ('2024-12-09', '2024-12-09T00:00:00-05:00'))] + [
    (G + 'us/market/stocks/2026-12-01', {'adjusted': 'false'}, {'T': 'AAPL', 'c': 1, 't': 1796158800000}, None, '2026-12-01T17:17:00-05:00'),
    (G + 'us/market/stocks/2026-12-01', {'adjusted': 'false', 'unit': 'second', 'n': '1', 'date': '2020-01-01'}, {'T': 'AAPL', 'c': 1, 't': 1796158800000}, None, '2026-12-01T17:17:00-05:00'),
    (G + 'global/market/crypto/2026-12-01', {}, {'T': 'X:BTCUSD', 'c': 1, 't': 1796169599999}, None, '2026-12-02T00:01:00+00:00'),
    (G + 'us/market/otc/2026-12-01', {}, {'T': 'ABCD', 'c': 1, 't': 1796158800000}, None, '2026-12-02T00:01:00-05:00'),
    ('/vX/reference/ipos', {}, IPO, 'listing_date', '2024-12-03T00:00:00-05:00'),
    ('/vX/reference/ipos', {'ticker': 'RACV'}, dict(IPO, ticker='RACV', listing_date='2026-12-02', last_updated='2026-12-16'), 'listing_date', '2026-12-17T00:00:00-05:00'),
    ('/benzinga/v1/earnings', {'ticker': 'NVDA'}, dict(BZ, actual_eps=0.402, last_updated='2024-06-10T21:26:13Z'), 'date', '2024-06-10T21:26:13+00:00'),
    ('/benzinga/v1/ratings', {'ticker': 'NVDA'}, dict(BZ, price_target=650, last_updated='2024-11-28T13:34:17Z'), 'date', '2024-11-28T13:34:17+00:00'),
    ('/benzinga/v1/guidance', {'ticker': 'NVDA'}, dict(BZ, last_updated='2023-11-21T21:21:00Z'), 'date', '2023-11-21T16:20:00-05:00')]
# dividends: the day after the declaration; a fund's more than 7 days ahead at 08:00 ET on its ex-date (quantum-reviewer 014f6e6e, 12-29)
dv = lambda t, w, x: {'ticker': t, 'declaration_date': w, 'ex_dividend_date': x, 'cash_amount': 1.0}
CASES += [(p, {'ticker': t}, dv(t, w, x), None, at) for p in ('/v3/reference/dividends', '/stocks/v1/dividends') for t, w, x, at in (
    ('SPY', '2026-01-02', '2026-06-18', '2026-06-18T08:00:00-04:00'), ('VGIT', '2022-01-03', '2022-12-01', '2022-12-01T08:00:00-05:00'),
    ('VGIT', '2026-06-25', '2026-07-01', '2026-06-26T00:00:00-04:00'), ('AAPL', '2026-01-29', '2026-02-09', '2026-01-30T00:00:00-05:00'),
    ('KO', '2026-02-19', '2026-06-15', '2026-02-20T00:00:00-05:00'))]
NOW = {}


def vendor(url, headers, timeout, data=None):
    q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query)); r, col = NOW['row'], NOW['col']
    return json.dumps({'status': 'OK', 'results': [r] if NOW['ignore'] or not col or r[col] <= q.get(col + '.lte', '9999') else []}).encode()


V._open = vendor; V._secrets = lambda d: d
ns = lambda t: int(t.timestamp()) * 10**9; bad = 0
for path, params, row, col, at in CASES:
    for ignore in (False, True):
        NOW.update(row=row, col=col, ignore=ignore); at_t = datetime.fromisoformat(at)
        for t, want in ((at_t, True), (at_t - timedelta(seconds=1), False)):
            tab, m = V.answer({'source': 'massive', 'path': path, 'params': params, 'as_of_ns': ns(t)})
            ok = (tab.num_rows == 1) == want and not m['refused']; bad += not ok
            print('PASS' if ok else 'FAIL', path, params or '', 'vendor ignores bound' if ignore else 'bound sent', t.isoformat(), tab.num_rows, m['refused'] or '')


def ask(path, params, at, results):
    V._open = lambda url, headers, timeout, data=None: json.dumps({'status': 'OK', 'results': results}).encode()
    return V.answer({'source': 'massive', 'path': path, 'params': params, 'as_of_ns': ns(datetime.fromisoformat(at))})


def say(ok, what, got):
    global bad
    bad += not ok; print('PASS' if ok else 'FAIL', what, got)


ms = lambda t: int(datetime.fromisoformat(t).timestamp()) * 1000
for tk in ('AAPL', 'I:SPX', 'X:BTCUSD'):   # the 09:58 minute is known 10:00; 19:59 is not, whatever n the caller sends
    for n in (None, '-600', '0', '1', '600'):
        p = {'timespan': 'minute', 'window': '5', 'limit': '2', 'order': 'desc', 'adjusted': 'false', **({'n': n} if n else {})}
        v = [{'timestamp': ms(f'2024-03-05T{h}:00-05:00'), 'value': x} for h, x in (('19:59', 2.0), ('09:58', 1.0))]
        t, m = ask('/v1/indicators/sma/' + tk, p, '2024-03-05T10:00:00-05:00', {'values': v})
        say(t.num_rows == 1 and t['value'].to_pylist() == [1.0] and not m['refused'], f'indicator {tk} n={n}', (t.num_rows, m['refused']))
for path, row in (('/v3/reference/tickers', {'ticker': 'RDDT'}), ('/v3/reference/options/contracts', {'ticker': 'O:AAPL261223C00280000'})):
    for cur in (None, 'YXA9'):
        t, m = ask(path, {'cursor': cur} if cur else {}, '2022-01-03T12:00:00-05:00', [row])
        say(bool(m['refused']) == bool(cur) and t.num_rows == (0 if cur else 1), f'{path} cursor={cur}', m['refused'])
for path, res, gone in (('/v3/reference/tickers', [{'ticker': 'TWTR', 'last_updated_utc': '2024-12-03'}], {'last_updated_utc'}),
                        ('/v3/reference/tickers/AAPL', {'ticker': 'AAPL', 'weighted_shares_outstanding': 1, 'market_cap': 2, 'share_class_shares_outstanding': 3}, {'weighted_shares_outstanding', 'market_cap'}),
                        ('/benzinga/v1/ratings', [dict(BZ, last_updated='2023-11-22T00:00:00Z', price_target=650, adjusted_price_target=65, previous_adjusted_price_target=60)], {'adjusted_price_target', 'previous_adjusted_price_target'}),
                        ('/v2/reference/news', [{'id': 'a', 'published_utc': '2023-11-22T00:00:00Z', 'insights': [{'sentiment': 'positive'}]}], {'insights'})):
    t, m = ask(path, {}, '2025-01-06T12:00:00-05:00', res)
    say(t.num_rows == 1 and not gone & set(t.column_names) and 'ticker' in t.column_names + ['ticker'] * ('id' in t.column_names), f'{path} withholds {sorted(gone)}', t.column_names)
sys.exit(bad > 0)
