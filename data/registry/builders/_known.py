"""COPY of read() and sql() in quantum-feed crates/qf-data/pipeline/qfdata/asof/known.py (quantum-data owns it; these builders run without
quantum-feed mounted). An input row is known from max(visible_at, first_held_ns): the time store_door serves it from."""
import os

HELD = "first_held_ns"
PLANT = 4_000_000_000_000_000_000


def _cols(path):
    import pyarrow.parquet as pq
    return pq.read_schema(path).names


def read(path, columns=None, filters=None):
    import numpy as np
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    names = _cols(path)
    want = None if columns is None else list(dict.fromkeys(list(columns) + ["visible_at"]))
    t = pq.read_table(path, columns=want + [HELD] if want is not None and HELD in names else want, filters=filters)
    if HELD in names:   # in int64 all the way: a nullable column becomes float64 in pandas and loses up to 128 ns
        h, va = pc.fill_null(t[HELD], 0).to_numpy(), t["visible_at"].to_numpy()
        t = t.drop([HELD])
        t = t.set_column(t.schema.get_field_index("visible_at"), "visible_at", [np.where(va < PLANT, np.maximum(va, h), va)])
    return t.to_pandas()


def sql(path):
    p = str(path).replace("'", "''")
    if HELD not in _cols(path):
        return f"(select * from read_parquet('{p}'))"
    return (f"(select * exclude ({HELD}) replace (case when visible_at < {PLANT} then greatest(visible_at, coalesce({HELD}, visible_at)) "
            f"else visible_at end as visible_at) from read_parquet('{p}'))")
