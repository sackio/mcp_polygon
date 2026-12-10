#!/usr/bin/env python3
"""One-snap gaps in a snapshot-based refdata input: entities present at snap i-1 and i+1 but absent at i.
A derived_asof store over such an input turns each gap into a false exit + re-entry (quantum-data m2d, 12-10).
Usage: check_snap_gaps.py <refdata parquet> <snap col> <entity col> [--max N]  -> exit 1 if any snap has > N gaps (default 20)."""
import sys, pandas as pd
p, sc, ec = sys.argv[1:4]; mx = int(sys.argv[sys.argv.index('--max') + 1]) if '--max' in sys.argv else 20
x = pd.read_parquet(p, columns=[sc, ec]).dropna(subset=[ec]); S = {s: set(g) for s, g in x.groupby(sc)[ec]}; k = sorted(S)
bad = [(str(k[i])[:10], len((S[k[i-1]] & S[k[i+1]]) - S[k[i]])) for i in range(1, len(k) - 1)]
over = [b for b in bad if b[1] > mx]
print(f'SNAPGAPS {p.rsplit("/",1)[-1]} snaps={len(k)} total={sum(n for _, n in bad)} over_{mx}={over}')
sys.exit(1 if over else 0)
