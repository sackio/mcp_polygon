"""Replay shape for Alpaca /v1beta1/options/snapshots (feed alpaca-options-data; massive owns replay data, Ben 11-18 11:34).
The historical-gate already builds Massive-backed option snapshots as of sim time t (_opt_snap: last quote <= t, day bar to t).
to_alpaca() turns those into Alpaca's response: {"snapshots": {OCC: {latestQuote, latestTrade, minuteBar, dailyBar,
prevDailyBar, greeks, impliedVolatility}}, "next_page_token": None}.

As-of rule (registry: alpaca_options_snapshots): every field is a quote/bar with timestamp <= t. Greeks and IV are NOT
Alpaca's numbers: Black-Scholes (no dividends) on the quote mid, underlying last trade <= t, r = RATE (default 4%),
T = time to 16:00 ET expiry in years. They are null when the mid is outside no-arbitrage bounds. latestTrade is null
(no options trade lookup in replay); prevDailyBar is null.
    from alpaca_options import to_alpaca
    body = to_alpaca(options_snapshot(u, q, t)["results"], t)"""
import math
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
ET = ZoneInfo('America/New_York')
RATE = 0.04


def _N(x): return 0.5 * (1 + math.erf(x / math.sqrt(2)))


def _bs(S, K, T, r, v, call):
    d1 = (math.log(S / K) + (r + v * v / 2) * T) / (v * math.sqrt(T)); d2 = d1 - v * math.sqrt(T)
    if call: return S * _N(d1) - K * math.exp(-r * T) * _N(d2), d1, d2
    return K * math.exp(-r * T) * _N(-d2) - S * _N(-d1), d1, d2


def greeks(S, K, T, price, call, r=RATE):
    """(iv, {delta, gamma, theta, vega, rho}) or (None, None). Bisection on vol in [1e-4, 5]."""
    if not all(x and x > 0 for x in (S, K, T, price)): return None, None
    lo_b = max(0.0, (S - K * math.exp(-r * T)) if call else (K * math.exp(-r * T) - S))
    if price <= lo_b or price >= (S if call else K): return None, None
    lo, hi = 1e-4, 5.0
    for _ in range(80):
        mid = (lo + hi) / 2
        if _bs(S, K, T, r, mid, call)[0] > price: hi = mid
        else: lo = mid
    v = (lo + hi) / 2; _, d1, d2 = _bs(S, K, T, r, v, call)
    pdf = math.exp(-d1 * d1 / 2) / math.sqrt(2 * math.pi); disc = math.exp(-r * T)
    delta = _N(d1) if call else _N(d1) - 1
    theta = (-S * pdf * v / (2 * math.sqrt(T)) - (r * K * disc * _N(d2) if call else -r * K * disc * _N(-d2))) / 365
    rho = (K * T * disc * _N(d2) if call else -K * T * disc * _N(-d2)) / 100
    return round(v, 6), {'delta': round(delta, 6), 'gamma': round(pdf / (S * v * math.sqrt(T)), 6),
                         'theta': round(theta, 6), 'vega': round(S * pdf * math.sqrt(T) / 100, 6), 'rho': round(rho, 6)}


def _iso(ns_or_ms):
    if ns_or_ms is None: return None
    x = ns_or_ms / (1e9 if ns_or_ms > 1e14 else 1e3)
    return datetime.fromtimestamp(x, timezone.utc).isoformat().replace('+00:00', 'Z')


def to_alpaca(results, t):
    """results: list (or one dict) of the gate's _opt_snap dicts; t: sim time (epoch seconds)."""
    if isinstance(results, dict): results = [results]
    out = {}
    for r in results:
        d = r.get('details') or {}; tk = (d.get('ticker') or '')[2:] if (d.get('ticker') or '').startswith('O:') else d.get('ticker')
        if not tk: continue
        q = r.get('last_quote') or {}; b = r.get('day') or {}
        S = (r.get('underlying_asset') or {}).get('price'); K = d.get('strike_price')
        iv = g = None
        if d.get('expiration_date') and q.get('midpoint'):
            exp = datetime.fromisoformat(d['expiration_date']).replace(hour=16, tzinfo=ET).timestamp()
            T = max(exp - t, 0) / (365 * 86400)
            iv, g = greeks(S, float(K) if K else None, T, q['midpoint'], d.get('contract_type') == 'call')
        out[tk] = {
            'latestQuote': {'ap': q.get('ask'), 'as': q.get('ask_size'), 'ax': None, 'bp': q.get('bid'), 'bs': q.get('bid_size'),
                            'bx': None, 'c': '', 't': _iso(q.get('last_updated'))} if q else None,
            'latestTrade': None,
            'dailyBar': {'o': b.get('open'), 'h': b.get('high'), 'l': b.get('low'), 'c': b.get('close'), 'v': b.get('volume'),
                         'vw': b.get('vwap'), 't': datetime.fromtimestamp(t, ET).replace(hour=0, minute=0, second=0, microsecond=0)
                         .astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')} if b else None,
            'minuteBar': None, 'prevDailyBar': None, 'greeks': g, 'impliedVolatility': iv}
    return {'snapshots': out, 'next_page_token': None}
