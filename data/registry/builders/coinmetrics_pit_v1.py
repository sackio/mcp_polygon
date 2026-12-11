#!/usr/bin/env python3
"""coin_mcap_daily_pit_v1 / btc_dominance_daily_pit_v1 / btc_hashrate_daily_pit_v1: PIT stamps on the Coin Metrics community pulls
(evolver needs asof:CRYPTO:market_cap + asof:CRYPTO:onchain, thread-quantum-navigator-1 12-10 6f7716cd, plan:P20).

Inputs (one-shot pulls, refresh none, file mtime 2026-10-11): refdata/coinmetrics_mcap_daily_long.parquet (date, asset, mcap_usd; 135 assets),
refdata/btc_dominance_daily_cm135.parquet (derived from the same pull), refdata/btc_hashrate_daily.parquet (Coin Metrics + blockchain.com).
available_at: MODELLED date D + 1 day 06:00 UTC (available_basis 'modelled_d+1_06Z'): a UTC-day value is complete only after D+1 00:00Z and
Coin Metrics publishes its daily close in the early hours of D+1. The values are as pulled on 2026-10-10/11, NOT as first published:
Coin Metrics restates supply/hash-rate history, so rows before pit_from are the vendor's later view (revisions class revisable).
Usage: coinmetrics_pit_v1.py [--capture]   (env OUT_DIR stages the outputs)
--capture (daily k8s CronJob massive-coinmetrics-capture, quantum-navigator 12-10 ee475d26): pull the last 10 days from the Coin Metrics community
API and APPEND rows not yet held with available_at = fetch time (available_basis 'fetched'): first-print from 2026-12-10, never rewriting a held row.
coinmetrics_onchain_pit_v1 (thread-quantum-navigator-1 12-11 61b187c1, evolver asof:CRYPTO:onchain): btc+eth daily, the community-tier metrics
ONCHAIN_M (+ FeeTotUSD = FeeTotNtv x PriceUSD, CapRealUSD = CapMrktCurUSD / CapMVRVCur). Paid-tier, NOT held: TxTfrValAdjUSD, DiffMean, NVTAdj, AdrNewCnt.
--onchain-history: full pull, available_at MODELLED D+1 06:00 UTC (revisable: vendor restates); --capture appends first prints (fetched).
Dominance rows from the capture carry btc_mcap / total_mcap_n_assets / n_assets / dom_incl_stables only (stable list not held; stable_* null)."""
import os, sys, time, requests, pandas as pd
R = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
IN = R + '/data/refdata/'; OD = os.environ.get('OUT_DIR') or IN
API = 'https://community-api.coinmetrics.io/v4/timeseries/asset-metrics'


def cm(assets, metric, start):
    out, p = [], {'assets': ','.join(assets), 'metrics': metric, 'frequency': '1d', 'start_time': start, 'page_size': 10000}
    url = API
    while url:
        r = requests.get(url, params=p, timeout=60); r.raise_for_status(); j = r.json()
        out += j.get('data', []); url = j.get('next_page_url'); p = None; time.sleep(0.5)
    d = pd.DataFrame(out)
    if d.empty: return d
    d['date'] = d.time.str[:10]; d[metric] = pd.to_numeric(d[metric], errors='coerce'); return d[['date', 'asset', metric]]


def append(name, new, key):
    o = os.path.join(OD, name + '.parquet'); old = pd.read_parquet(o)
    new = new[~new.set_index(key).index.isin(old.set_index(key).index)]
    new = new[pd.to_datetime(new.date) < pd.Timestamp.now(tz='UTC').tz_localize(None).normalize()]   # only complete UTC days
    if new.empty: print(name, 'no new rows'); return
    out = pd.concat([old, new[[c for c in old.columns if c in new.columns]]], ignore_index=True).sort_values(key).reset_index(drop=True)
    out.to_parquet(o + '.part', index=False); os.replace(o + '.part', o); print(name, 'appended', len(new), new.date.min(), new.date.max())


ONCHAIN_A = ['btc', 'eth']
ONCHAIN_M = ['TxCnt', 'TxTfrCnt', 'FeeTotNtv', 'PriceUSD', 'AdrActCnt', 'SplyCur', 'IssTotNtv', 'IssTotUSD', 'CapMrktCurUSD', 'CapMVRVCur',
             'HashRate', 'BlkCnt', 'FlowInExUSD', 'FlowOutExUSD', 'SplyExNtv', 'SplyExUSD']


def onchain(start):
    d = None
    for m in ONCHAIN_M:
        x = cm(ONCHAIN_A, m, start)
        if x.empty: continue
        d = x if d is None else d.merge(x, on=['date', 'asset'], how='outer')
    d['FeeTotUSD'] = d.FeeTotNtv * d.PriceUSD; d['CapRealUSD'] = d.CapMrktCurUSD / d.CapMVRVCur
    return d.sort_values(['date', 'asset']).reset_index(drop=True)


if '--onchain-history' in sys.argv:
    d = onchain(os.environ.get('ONCHAIN_START', '2009-01-03'))
    d = d[pd.to_datetime(d.date) < pd.Timestamp.now(tz='UTC').tz_localize(None).normalize()]
    assert not d.duplicated(['date', 'asset']).any()
    d['available_at'] = (pd.to_datetime(d.date).dt.tz_localize('UTC') + pd.Timedelta(days=1, hours=6)).astype('datetime64[ns, UTC]')
    d['available_basis'] = 'modelled_d+1_06Z'
    o = os.path.join(OD, 'coinmetrics_onchain_pit_v1.parquet'); d.to_parquet(o + '.part', index=False); os.replace(o + '.part', o)
    print('coinmetrics_onchain_pit_v1', len(d), d.date.min(), d.date.max()); sys.exit(0)
if '--capture' in sys.argv:
    now = pd.Timestamp.now(tz='UTC').floor('s'); start = (now - pd.Timedelta(days=int(os.environ.get('CAPTURE_DAYS', '10')))).strftime('%Y-%m-%d')
    assets = sorted(pd.read_parquet(os.path.join(OD, 'coin_mcap_daily_pit_v1.parquet'), columns=['asset']).asset.unique())
    m = pd.concat([cm(assets[i:i + 40], 'CapMrktCurUSD', start) for i in range(0, len(assets), 40)], ignore_index=True)
    m = m.rename(columns={'CapMrktCurUSD': 'mcap_usd'}).dropna(subset=['mcap_usd'])
    st = dict(available_at=now.as_unit('ns'), available_basis='fetched')
    append('coin_mcap_daily_pit_v1', m.assign(**st), ['date', 'asset'])
    g = m.groupby('date').agg(total_mcap_n_assets=('mcap_usd', 'sum'), n_assets=('asset', 'nunique')).reset_index()
    g = g.merge(m[m.asset == 'btc'][['date', 'mcap_usd']].rename(columns={'mcap_usd': 'btc_mcap'}), on='date')
    g['dom_incl_stables'] = g.btc_mcap / g.total_mcap_n_assets
    append('btc_dominance_daily_pit_v1', g.assign(stable_mcap=None, dom_excl_stables=None, **st), ['date'])
    h = cm(['btc'], 'HashRate', start).rename(columns={'HashRate': 'hashrate_cm_ths'}).drop(columns='asset')
    append('btc_hashrate_daily_pit_v1', h.assign(hashrate_bc_ths=None, **st), ['date'])
    if os.path.exists(os.path.join(OD, 'coinmetrics_onchain_pit_v1.parquet')):
        append('coinmetrics_onchain_pit_v1', onchain(start).assign(**st), ['date', 'asset'])
    sys.exit(0)
for src, dst, key in [('coinmetrics_mcap_daily_long', 'coin_mcap_daily_pit_v1', ['date', 'asset']),
                      ('btc_dominance_daily_cm135', 'btc_dominance_daily_pit_v1', ['date']),
                      ('btc_hashrate_daily', 'btc_hashrate_daily_pit_v1', ['date'])]:
    d = pd.read_parquet(IN + src + '.parquet')
    assert not d.duplicated(key).any(), src
    d['available_at'] = (pd.to_datetime(d.date).dt.tz_localize('UTC') + pd.Timedelta(days=1, hours=6)).astype('datetime64[ns, UTC]')
    d['available_basis'] = 'modelled_d+1_06Z'
    d = d.sort_values(key).reset_index(drop=True)
    o = os.path.join(OD, dst + '.parquet'); d.to_parquet(o + '.part', index=False); os.replace(o + '.part', o)
    print(dst, len(d), d.date.min(), d.date.max())
