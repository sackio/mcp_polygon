#!/usr/bin/env python3
"""tick_size_regime_v1: the minimum quoting increment for US NMS stocks by price band and date, as DATA (quantum-navigator ASSIGN 12-10
a6517b1a item 5 + 74b62ec3, memo 8adf009b: replaces qf-library tape/big_move.rs:164 `if price < 1.0 {0.0001} else {0.01}`; plan:P20).
Rows are the rule as PUBLISHED, each known from its Federal Register / SEC publication (stamp_trusted: a publication date is a genuine
stamp), effective from its compliance date. key (band, known_at), latest_per [band]: a later publication re-versions a band.
  SEC Rule 612 (Regulation NMS, Release 34-51808, 70 FR 37496, published 2005-06-29): no quote/order in an increment smaller than
    $0.01 at or above $1.00, nor smaller than $0.0001 below $1.00; compliance 2005-08-29 as adopted.
  Extension (Release 34-52196, published 2005-08-08; SEC press release 2005-106): Rule 612 compliance moved to 2006-01-31.
NOT here, on purpose:
  * the 2016-10-03..2018-09-28 FINRA Tick Size Pilot ($0.05 for test-group symbols): per-symbol, already the store tick_size_pilot_v1;
  * the amended Rule 612 $0.005 increment (Release 34-101070, 2024-09-18): as of 2026-12-10 no exchange designation file is held and
    our NBBO shows no half-cent quotes (0 of 22,000 across F, BAC, SOFI, T, NIO, 12-08/12-10), so it is not operating. Its rows are
    added from the designation files when they exist (quantum-navigator 74b62ec3), never inferred from the rule text.
Before 2005-06-29 the store has no row (pre-Reg NMS increments were per-exchange rules; a replay before it gets no increment).
APPEND-ONLY: existing rows must be an exact subset of the new derivation, else REFUSED.  Usage: tick_size_regime_v1.py"""
import os, sys, pandas as pd
RD = os.environ.get('TICK_OUT_DIR') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
OUT = os.path.join(RD, 'tick_size_regime_v1.parquet')
ET = 'America/New_York'
R612 = 'SEC Rule 612, Regulation NMS (Release 34-51808, 70 FR 37496, 2005-06-29)'
EXT = 'Rule 612 compliance extension (Release 34-52196, published 2005-08-08; SEC press release 2005-106)'
# band, price_min (inclusive), price_max (exclusive), increment, effective_from, published (known_at = 00:00 ET of the publication day), source
ROWS = [('ge_1.00', 1.00, None, 0.01, '2005-08-29', '2005-06-29', R612),
        ('lt_1.00', 0.00, 1.00, 0.0001, '2005-08-29', '2005-06-29', R612),
        ('ge_1.00', 1.00, None, 0.01, '2006-01-31', '2005-08-08', EXT),
        ('lt_1.00', 0.00, 1.00, 0.0001, '2006-01-31', '2005-08-08', EXT)]
COLS = ['band', 'price_min', 'price_max', 'increment', 'effective_from', 'known_at', 'scope', 'source']
new = pd.DataFrame([dict(band=b, price_min=lo, price_max=hi, increment=inc, effective_from=eff,
                         known_at=pd.Timestamp(pub + ' 00:00', tz=ET).tz_convert('UTC'), scope='NMS stock quotes and orders (all venues)', source=src)
                    for b, lo, hi, inc, eff, pub, src in ROWS], columns=COLS)
new['known_at'] = new.known_at.astype('datetime64[us, UTC]')
k = ['band', 'known_at']
if os.path.exists(OUT):
    old = pd.read_parquet(OUT)[COLS]
    m = old.merge(new, on=k, how='left', suffixes=('_o', ''), indicator=True)
    if (m._merge != 'both').any(): sys.exit(f'REFUSED: {int((m._merge != "both").sum())} stored rows not in the new derivation')
    for c in [c for c in COLS if c not in k]:
        p, q = m[c + '_o'].astype('object'), m[c].astype('object'); d = ~((p == q) | (p.isna() & q.isna()))
        if d.any(): sys.exit(f'REFUSED: column {c} differs on {int(d.sum())} stored rows')
new = new.sort_values(k).reset_index(drop=True)
new.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print(new[['band', 'increment', 'effective_from', 'known_at']].to_string()); print('tick_size_regime rows', len(new))
