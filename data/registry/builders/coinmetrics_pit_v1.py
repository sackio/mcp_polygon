#!/usr/bin/env python3
"""coin_mcap_daily_pit_v1 / btc_dominance_daily_pit_v1 / btc_hashrate_daily_pit_v1: PIT stamps on the Coin Metrics community pulls
(evolver needs asof:CRYPTO:market_cap + asof:CRYPTO:onchain, thread-quantum-navigator-1 12-10 6f7716cd, plan:P20).

Inputs (one-shot pulls, refresh none, file mtime 2026-10-11): refdata/coinmetrics_mcap_daily_long.parquet (date, asset, mcap_usd; 135 assets),
refdata/btc_dominance_daily_cm135.parquet (derived from the same pull), refdata/btc_hashrate_daily.parquet (Coin Metrics + blockchain.com).
available_at: MODELLED date D + 1 day 06:00 UTC (available_basis 'modelled_d+1_06Z'): a UTC-day value is complete only after D+1 00:00Z and
Coin Metrics publishes its daily close in the early hours of D+1. The values are as pulled on 2026-10-10/11, NOT as first published:
Coin Metrics restates supply/hash-rate history, so rows before pit_from are the vendor's later view (revisions class revisable).
Usage: coinmetrics_pit_v1.py   (env OUT_DIR stages the outputs)"""
import os, pandas as pd
R = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
IN = R + '/data/refdata/'; OD = os.environ.get('OUT_DIR') or IN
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
