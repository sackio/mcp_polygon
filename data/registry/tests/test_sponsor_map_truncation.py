"""sponsor_ticker_map_pit_v1 truncation gate (navigator c2f8d313, 12-08): every decision must be decidable from snapshots <= t. For each t,
the builder is re-run on snapshots <= t only (SNAP_MAX=t) and every version known by t in the full build must be identical (same keys,
same mapped/cik/match, same available_at) in the truncated build. Usage: test_sponsor_map_truncation.py <full.parquet> <t> <trunc.parquet> ..."""
import sys, pandas as pd
full = pd.read_parquet(sys.argv[1]); a = sys.argv[2:]; bad = 0
K = ['source', 'source_name', 'ticker', 'available_at', 'mapped', 'cik', 'match_type', 'confidence', 'snap']
for t, f in zip(a[::2], a[1::2]):
    tr = pd.read_parquet(f); fu = full[full.snap <= t]
    x = fu[K].astype(str).merge(tr[K].astype(str), how='outer', indicator=True)
    d = x[x._merge != 'both']; bad += len(d)
    print(f't={t}: full versions known by t {len(fu)} | truncated build {len(tr)} | differing {len(d)} (decisions {int(fu.mapped.sum())} opens, {int((~fu.mapped).sum())} closes)')
    if len(d): print(d.head(6).to_string())
print('PASS' if not bad else f'FAIL {bad}'); sys.exit(1 if bad else 0)
