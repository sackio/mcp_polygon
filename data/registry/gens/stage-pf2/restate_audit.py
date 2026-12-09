#!/usr/bin/env python3
"""Preliminary vs final audit (massive 12-06, Ben #quantum-navigator 15:00Z via quantum-navigator, plan P18).
For each dataset carrying reported actuals, walk its snapshot captures in order (data/refdata/_snapshots/<name>/_captures.tsv)
and per key record the first non-null value (and capture time) and the first capture where a DIFFERENT non-null value appears.
Reports keys measured (ever non-null), keys restated (>=2 distinct non-null values), restatement delay p50/p90/max hours
(first non-null capture -> first capture showing the changed value), and the share of restated keys whose LIVE (latest) file
row still carries anything that would let a replay recover the preliminary (versioned rows = >1 row per key in the live file).
Run: python3 restate_audit.py [OUT.tsv]"""
import os, sys, json
import pandas as pd, numpy as np, pyarrow.parquet as pq
SNAP = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_snapshots'
SETS = {   # name: (key cols, value cols)
    'benzinga_earnings_full': (['benzinga_id'], ['actual_eps', 'actual_revenue']),
    'benzinga_earnings_vintages_v1': (['benzinga_id'], ['actual_eps', 'actual_revenue']),
    'eps_ttm_pit_v1': (['ticker', 'report_date'], ['actual_eps']),
    'eps_ttm_pit_v2': (['ticker', 'report_date'], ['actual_eps']),
    'financials_bulk_v1': (['ticker', 'period_end'], ['revenue', 'consolidated_net_income_loss']),
    'financials_bulk_v1_pit': (['ticker', 'period_end'], ['revenue', 'consolidated_net_income_loss']),
}
out = []
for name, (key, vals) in SETS.items():
    cap = pd.read_csv(f'{SNAP}/{name}/_captures.tsv', sep='\t').sort_values('capture_at')
    state = {}
    live_multi = None
    for _, c in cap.iterrows():
        p = f'{SNAP}/{name}/{c.file}'
        if not os.path.exists(p):
            continue
        cols = [x for x in key + vals if x in pq.ParquetFile(p).schema_arrow.names]
        d = pd.read_parquet(p, columns=cols)
        t = pd.Timestamp(c.capture_at)
        for v in vals:
            if v not in d.columns:
                continue
            x = d[key + [v]].dropna(subset=[v]).drop_duplicates(key, keep='last')
            s_ = pd.Series(x[v].round(6).values, index=pd.Index(x[key].astype(str).agg('|'.join, axis=1), name='k'))
            st = state.setdefault(v, pd.DataFrame(columns=['fv', 'ft', 'ct']))
            new_k = s_.index.difference(st.index)
            if len(new_k):
                st = pd.concat([st, pd.DataFrame({'fv': s_[new_k].values, 'ft': t, 'ct': pd.NaT}, index=new_k)])
            com = s_.index.intersection(st.index)
            m = st.loc[com, 'ct'].isna().values & (st.loc[com, 'fv'].values != s_[com].values)
            st.loc[com[m], 'ct'] = t
            state[v] = st
        live = d   # last readable capture
    live_multi = int(live.duplicated(key).sum())
    allk = set().union(*[set(st.index) for st in state.values()]) if state else set()
    rk = set().union(*[set(st.index[st.ct.notna()]) for st in state.values()]) if state else set()
    dl = np.concatenate([((pd.to_datetime(st.ct[st.ct.notna()], utc=True) - pd.to_datetime(st.ft[st.ct.notna()], utc=True)).dt.total_seconds() / 3600).values for st in state.values()]) if state else np.array([])
    keys = allk
    out.append(dict(dataset=name, captures=len(cap), keys_measured=len(keys), keys_restated=len(rk),
                    by_field={v: int(st.ct.notna().sum()) for v, st in state.items()},
                    delay_h_p50=round(float(np.percentile(dl, 50)), 1) if len(dl) else None,
                    delay_h_p90=round(float(np.percentile(dl, 90)), 1) if len(dl) else None,
                    delay_h_max=round(float(dl.max()), 1) if len(dl) else None,
                    live_rows_dup_key=live_multi, first_capture=str(cap.capture_at.iloc[0])))
    print(json.dumps(out[-1]), flush=True)
pd.DataFrame(out).to_csv(sys.argv[1] if len(sys.argv) > 1 else '/dev/stdout', sep='\t', index=False)
