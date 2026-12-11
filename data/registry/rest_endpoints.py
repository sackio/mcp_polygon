#!/usr/bin/env python3
"""massive's REST endpoint list for qf-engine `registry-check --rest` (P1 Registry whole; consumer_registry.rs @ f418f7a6e).

  python3 data/registry/rest_endpoints.py [--qf /mnt/nas/data/code/quantum-feed]
    -> data/registry/rest_endpoints.json  [{"path": <template>, "asof": {...} | null, ...}, ...]

One row per rule in quantum-feed's qfdata/asof/replay_door.ENDPOINTS (imported, never copied). `path` is the template a
consumer file writes in `rest`; each is self-tested against the door's own classify(). `asof` is non-null exactly when the
door would admit the call today: class history/now (or vendor_asof listed in PROBED) and every dataset it serves from has
a pit_from in registry_v0.json. Otherwise `asof` is null and `refused` gives the door's refusal code, so `check` refuses at
registration what the door would refuse at replay. Re-run after every registry_v0.py run; commit the output.
"""
import argparse, json, os, sys

REG = os.path.dirname(os.path.abspath(__file__))

# rule id -> (template a consumer writes, a concrete path the door must classify to that rule)
TEMPLATES = {
    'aggs_range': ('/v2/aggs/ticker/{stocksTicker}/range/{multiplier}/{timespan}/{from}/{to}', '/v2/aggs/ticker/AAPL/range/1/minute/2024-01-02/2024-01-03'),
    'aggs_prev': ('/v2/aggs/ticker/{stocksTicker}/prev', '/v2/aggs/ticker/AAPL/prev'),
    'aggs_grouped': ('/v2/aggs/grouped/locale/us/market/stocks/{date}', '/v2/aggs/grouped/locale/us/market/stocks/2024-01-02'),
    'open_close': ('/v1/open-close/{stocksTicker}/{date}', '/v1/open-close/AAPL/2024-01-02'),
    'trades_v3': ('/v3/trades/{stockTicker}', '/v3/trades/AAPL'),
    'quotes_v3_opt': ('/v3/quotes/{optionsTicker}', '/v3/quotes/O:SPY261218C00600000'),
    'quotes_v3': ('/v3/quotes/{stockTicker}', '/v3/quotes/AAPL'),
    'splits': ('/v3/reference/splits', '/v3/reference/splits'),
    'ticker_events': ('/vX/reference/tickers/{id}/events', '/vX/reference/tickers/AAPL/events'),
    'benzinga': ('/benzinga/v1/{endpoint}', '/benzinga/v1/news'),
    'last_trade': ('/v2/last/trade/{stocksTicker}', '/v2/last/trade/AAPL'),
    'last_nbbo': ('/v2/last/nbbo/{stocksTicker}', '/v2/last/nbbo/AAPL'),
    'snapshot_ticker': ('/v2/snapshot/locale/us/markets/stocks/tickers/{stocksTicker}', '/v2/snapshot/locale/us/markets/stocks/tickers/AAPL'),
    'snapshot_tickers': ('/v2/snapshot/locale/us/markets/stocks/tickers', '/v2/snapshot/locale/us/markets/stocks/tickers'),
    'snapshot_movers': ('/v2/snapshot/locale/us/markets/stocks/{direction}', '/v2/snapshot/locale/us/markets/stocks/gainers'),
    'snapshot_options': ('/v3/snapshot/options/{underlyingAsset}', '/v3/snapshot/options/AAPL'),
    'snapshot_indices': ('/v3/snapshot/indices', '/v3/snapshot/indices'),
    'market_status_now': ('/v1/marketstatus/now', '/v1/marketstatus/now'),
    'market_upcoming': ('/v1/marketstatus/upcoming', '/v1/marketstatus/upcoming'),
    'ticker_types': ('/v3/reference/tickers/types', '/v3/reference/tickers/types'),
    'ticker_reference': ('/v3/reference/tickers', '/v3/reference/tickers'),
    'ticker_details': ('/v3/reference/tickers/{ticker}', '/v3/reference/tickers/AAPL'),
    'option_contracts': ('/v3/reference/options/contracts', '/v3/reference/options/contracts'),
    'financials': ('/vX/reference/financials', '/vX/reference/financials'),
    'short_interest': ('/stocks/v1/short-interest', '/stocks/v1/short-interest'),
    'etf_global': ('/etf-global/{endpoint}', '/etf-global/v1/constituents'),
    'tmx': ('/tmx/{endpoint}', '/tmx/v1/corporate-events'),
    'dividends': ('/v3/reference/dividends', '/v3/reference/dividends'),
    'benzinga_news': ('/benzinga/v2/news', '/benzinga/v2/news'),
    'benzinga_ratings': ('/benzinga/v1/ratings', '/benzinga/v1/ratings'),
    'benzinga_guidance': ('/benzinga/v1/guidance', '/benzinga/v1/guidance'),
    'treasury_yields': ('/fed/v1/treasury-yields', '/fed/v1/treasury-yields'),
    'financials_other': ('/stocks/financials/{endpoint}', '/stocks/financials/v1/income-statements'),
    'short_volume': ('/stocks/v1/short-volume', '/stocks/v1/short-volume'),
    'congress_trades': ('/qf/v1/congress-trades', '/qf/v1/congress-trades'),
    'listing_notices': ('/qf/v1/listing-notices', '/qf/v1/listing-notices'),
    'security_types': ('/qf/v1/security-types', '/qf/v1/security-types'),   # quantum-feed 0f2e04777 (replay_door HISTORY route)
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--qf', default='/mnt/nas/data/code/quantum-feed')
    ap.add_argument('--registry', default=os.path.join(REG, 'registry_v0.json'))
    ap.add_argument('--out', default=os.path.join(REG, 'rest_endpoints.json'))
    a = ap.parse_args()
    sys.path.insert(0, os.path.join(a.qf, 'crates/qf-data/pipeline'))
    from qfdata.asof import replay_door as D
    reg = json.load(open(a.registry))
    pit = {d['name']: d.get('pit_from') for d in reg['datasets']}
    rids = [e[0] for e in D.ENDPOINTS]
    if set(rids) != set(TEMPLATES):
        sys.exit(f'TEMPLATES out of step with replay_door.ENDPOINTS: missing {sorted(set(rids) - set(TEMPLATES))} extra {sorted(set(TEMPLATES) - set(rids))}')
    out = []
    for rid, _rx, cls, how, ds in D.ENDPOINTS:
        tpl, probe = TEMPLATES[rid]
        c = D.classify(probe)
        if c is None or c[0] != rid:
            sys.exit(f'{rid}: probe {probe} classifies as {c and c[0]}')
        refused = None
        if cls == D.CURRENT_VALUE:
            refused = 'current_value'
        elif cls == D.VENDOR_ASOF and rid not in D.PROBED:
            refused = 'vendor_asof_unprobed'
        elif any(pit.get(d) is None for d in ds):
            refused = 'no_pit_from'
        pf = {d: pit.get(d) for d in ds}
        row = {'path': tpl, 'rule_id': rid, 'class': cls,
               'asof': None if refused else {'rule_id': rid, 'class': cls, 'how': how, 'datasets': list(ds),
                                             'pit_from': max(pf.values()), 'registry_generation': reg['generation']}}
        if refused:
            row['refused'] = refused
            row['datasets'] = {d: v for d, v in pf.items()}
        out.append(row)
    tmp = a.out + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(out, f, indent=1, ensure_ascii=False)
        f.write('\n')
    os.replace(tmp, a.out)
    n = sum(1 for r in out if r['asof'])
    by = {}
    for r in out:
        by[r.get('refused', 'asof')] = by.get(r.get('refused', 'asof'), 0) + 1
    print(f'REST_ENDPOINTS rows={len(out)} with_asof={n} {by} generation={reg["generation"][:12]} out={a.out}')


if __name__ == '__main__':
    main()
