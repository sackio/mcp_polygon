"""landing stamp for in-place rebuilt files (quantum-data + quantum-navigator 11-27 no-lookahead audit).
stamp(o, out, cut): o['available_at'] (the event/rule time) becomes max(rule, LANDING) for every row whose rule time is >= cut, where LANDING
is the wall-clock write time of the build that first carried that exact row (hash of every other column, so a revised row is new), ceil to the
minute + 10 min so it never precedes the os.replace that publishes it. A row already in `out` keeps the stamp it was given then. Rows with
rule < cut keep the rule (history: no landing record). Call just before writing `out`."""
import os
import pandas as pd, pyarrow.parquet as pq


def stamp(o, out, cut, col='available_at'):
    cut = pd.Timestamp(cut, tz='America/New_York') if pd.Timestamp(cut).tzinfo is None else pd.Timestamp(cut)
    rule = pd.to_datetime(o[col], utc=True)
    cols = [c for c in o.columns if c != col]
    h = pd.util.hash_pandas_object(o[cols].astype(str), index=False).values
    now = pd.Timestamp.now(tz='UTC').ceil('min') + pd.Timedelta(minutes=10)
    land = pd.Series(now, index=o.index)
    if os.path.exists(out) and col in pq.read_schema(out).names:
        p = pd.read_parquet(out)
        pc = [c for c in cols if c in p.columns]
        if pc == cols:
            ph = pd.Series(pd.to_datetime(p[col], utc=True).values, index=pd.util.hash_pandas_object(p[cols].astype(str), index=False).values)
            ph = ph[~ph.index.duplicated(keep='first')]
            m = pd.to_datetime(pd.Series(h).map(ph), utc=True); m.index = o.index; land = m.fillna(now)
    meas = pd.concat([rule, land], axis=1).max(axis=1)
    return rule.where(rule < cut.tz_convert('UTC'), meas)
