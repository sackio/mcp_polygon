#!/usr/bin/env python3
"""wire_minute: quantum-engine's captured live minute bars (wire-keep time_1m) -> one parquet per ET session date, ticker-sorted,
for the replay door's minute aggs on D >= 2026-11-14 (massive/p7q; quantum-navigator 11-27 20:10, read traps quantum-engine 20:10).
  src  /mnt/nas/data/quantum/capture/wire-keep/<UTC date>/<UTC HH>.parquet (recv_ns, subject, payload msgpack Bar); <date>.inflight skipped
  out  /mnt/overflow/massive/wire_minute_v1/<ET date>.parquet: ticker, window_start (ns), o, h, l, c, v, n, recv_ns
Rules: window_start = payload e - 60 s (e is the minute-aligned window end; s is the first tick, not aligned); subjects market.stocks.bar.time_1m.<SYM>; the FIRST recv_ns per (ticker, window_start) wins (re-emits on reconnect are dupes) and is
the available time; an ET date D is built from UTC hour files D 03:00 .. D+1 06:00 (a minute can land in the next receipt hour) and only when
every one of those files exists outside an .inflight dir; vendor-late bars kept; capture holes stay missing, never filled.
Usage: wire_minute.py [YYYY-MM-DD ...]   (default: every complete ET date from 2026-11-09 not built yet)"""
import os, sys, struct, datetime as dt
from zoneinfo import ZoneInfo
import pyarrow as pa, pyarrow.parquet as pq, pyarrow.dataset as ds, pyarrow.compute as pc

SRC = '/mnt/nas/data/quantum/capture/wire-keep'
OUT = '/mnt/overflow/massive/wire_minute_v1'
ET = ZoneInfo('America/New_York'); UTC = dt.timezone.utc
PFX = 'market.stocks.bar.time_1m.'


def unpack(b, i=0):
    """msgpack subset (maps, str, floats, ints, nil, bool, arrays) -> (value, next index)."""
    c = b[i]
    if c <= 0x7f: return c, i + 1
    if 0x80 <= c <= 0x8f: return _map(b, i + 1, c & 0x0f)
    if 0x90 <= c <= 0x9f: return _arr(b, i + 1, c & 0x0f)
    if 0xa0 <= c <= 0xbf: n = c & 0x1f; return b[i + 1:i + 1 + n].decode(), i + 1 + n
    if c >= 0xe0: return c - 0x100, i + 1
    if c == 0xc0: return None, i + 1
    if c == 0xc2: return False, i + 1
    if c == 0xc3: return True, i + 1
    if c == 0xcb: return struct.unpack_from('>d', b, i + 1)[0], i + 9
    if c == 0xca: return struct.unpack_from('>f', b, i + 1)[0], i + 5
    if c == 0xcc: return b[i + 1], i + 2
    if c == 0xcd: return struct.unpack_from('>H', b, i + 1)[0], i + 3
    if c == 0xce: return struct.unpack_from('>I', b, i + 1)[0], i + 5
    if c == 0xcf: return struct.unpack_from('>Q', b, i + 1)[0], i + 9
    if c == 0xd0: return struct.unpack_from('>b', b, i + 1)[0], i + 2
    if c == 0xd1: return struct.unpack_from('>h', b, i + 1)[0], i + 3
    if c == 0xd2: return struct.unpack_from('>i', b, i + 1)[0], i + 5
    if c == 0xd3: return struct.unpack_from('>q', b, i + 1)[0], i + 9
    if c == 0xd9: n = b[i + 1]; return b[i + 2:i + 2 + n].decode(), i + 2 + n
    if c == 0xda: n = struct.unpack_from('>H', b, i + 1)[0]; return b[i + 3:i + 3 + n].decode(), i + 3 + n
    if c == 0xde: return _map(b, i + 3, struct.unpack_from('>H', b, i + 1)[0])
    if c == 0xdc: return _arr(b, i + 3, struct.unpack_from('>H', b, i + 1)[0])
    raise ValueError(f'msgpack byte 0x{c:02x} not handled')


def _map(b, i, n):
    d = {}
    for _ in range(n):
        k, i = unpack(b, i); v, i = unpack(b, i); d[k] = v
    return d, i


def _arr(b, i, n):
    a = []
    for _ in range(n):
        v, i = unpack(b, i); a.append(v)
    return a, i


def hours(d):
    """UTC hour files covering ET date d, plus the next receipt hour."""
    t0 = dt.datetime.combine(d, dt.time(), ET).astimezone(UTC) - dt.timedelta(hours=1)
    t1 = dt.datetime.combine(d + dt.timedelta(days=1), dt.time(), ET).astimezone(UTC) + dt.timedelta(hours=1)
    out, t = [], t0
    while t <= t1:
        out.append(f'{SRC}/{t:%Y-%m-%d}/{t:%H}.parquet'); t += dt.timedelta(hours=1)
    return out


def build(d):
    files = hours(d)
    miss = [f for f in files if not os.path.exists(f)]
    if miss:
        return f'{d} skip: {len(miss)} hour files absent or inflight (first {miss[0]})'
    lo = int(dt.datetime.combine(d, dt.time(), ET).timestamp()) * 10 ** 9
    hi = int(dt.datetime.combine(d + dt.timedelta(days=1), dt.time(), ET).timestamp()) * 10 ** 9
    from array import array
    T, W, R, N = [], array('q'), array('q'), array('q')
    O, H, L, C, V = (array('d') for _ in range(5))
    intern = {}
    nan = float('nan')
    for f in files:
        sc = ds.dataset(f).scanner(columns=['recv_ns', 'subject', 'payload'], filter=pc.starts_with(ds.field('subject'), PFX), batch_size=16384, batch_readahead=1, fragment_readahead=1)
        for bt in sc.to_batches():
            for rn, sj, pl in zip(bt.column(0).to_pylist(), bt.column(1).to_pylist(), bt.column(2).to_pylist()):
                m, _ = unpack(pl)
                e0 = m.get('e')   # window END is minute-aligned; 's' is the first tick's time, not the window start
                if e0 is None:
                    continue
                s0 = e0 - 60 * 10 ** 9
                if not lo <= s0 < hi:
                    continue
                tk = sj[len(PFX):]; T.append(intern.setdefault(tk, tk)); W.append(s0); R.append(rn)
                for arr, k in ((O, 'o'), (H, 'h'), (L, 'l'), (C, 'c'), (V, 'v')):
                    x = m.get(k); arr.append(nan if x is None else float(x))
                N.append(int(m.get('n') or 0))
    if not T:
        return f'{d} empty: no time_1m bars'
    t = pa.table({'ticker': T, 'window_start': pa.array(W, pa.int64()), 'o': pa.array(O), 'h': pa.array(H), 'l': pa.array(L),
                  'c': pa.array(C), 'v': pa.array(V), 'n': pa.array(N, pa.int64()), 'recv_ns': pa.array(R, pa.int64())})
    del T, W, R, N, O, H, L, C, V
    t = t.sort_by([('ticker', 'ascending'), ('window_start', 'ascending'), ('recv_ns', 'ascending')])
    tk, ws = t['ticker'], t['window_start']
    keep = pc.or_(pc.not_equal(tk.slice(1), tk.slice(0, len(t) - 1)), pc.not_equal(ws.slice(1), ws.slice(0, len(t) - 1)))
    keep = pa.concat_arrays([pa.array([True])] + [c for c in keep.chunks])
    ndup = len(t) - pc.sum(keep).as_py()
    t = t.filter(keep)
    os.makedirs(OUT, exist_ok=True)
    tmp = f'{OUT}/.{d}.parquet.tmp'
    pq.write_table(t, tmp, row_group_size=50000, compression='zstd')
    os.replace(tmp, f'{OUT}/{d}.parquet')
    return f'{d} wrote {t.num_rows} bars ({ndup} re-emits dropped), {len(pc.unique(t["ticker"]))} tickers, recv {pc.min(t["recv_ns"]).as_py()}..{pc.max(t["recv_ns"]).as_py()}'


def main():
    if sys.argv[1:]:
        days = [dt.date.fromisoformat(x) for x in sys.argv[1:]]
    else:
        days, d, today = [], dt.date(2026, 11, 9), dt.datetime.now(ET).date()
        while d < today:
            if d.weekday() < 5 and not os.path.exists(f'{OUT}/{d}.parquet'):
                days.append(d)
            d += dt.timedelta(days=1)
    for d in days:
        print(build(d), flush=True)
    print('wire_minute_done', flush=True)


if __name__ == '__main__':
    main()
