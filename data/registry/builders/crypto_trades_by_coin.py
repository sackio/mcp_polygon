#!/usr/bin/env python3
"""crypto_trades_by_coin_v1 (tradedesk centralization sweep 10-29, crypto-pm): per-coin repartition of quantum-data's sorted crypto
trades corpus /mnt/nas/data/quantum/replay/ts-sorted/global_crypto/trades_v1/YYYY/MM/DD.parquet into
OUT/coin=<BASE-QUOTE>/YYYY-MM.parquet (ticker 'X:BTC-USD' -> coin=BTC-USD; same columns as the source, rows in source order,
i.e. participant_timestamp order); id and conditions are cast to string (source types drift across days). One month per call; a month file is written as .tmp and renamed when the month completes.
Reads paced to <= PACE_MBPS (default 4 MB/s, cluster NAS-hog rule 11-02). Placement (cluster 11-02): NAS overflow,
server4 path /mnt/overflow/massive/crypto_trades_by_coin_v1.
usage: crypto_trades_by_coin.py YYYY-MM [OUT]     |   --index=N  (N -> month N after 2017-10, for the k8s Indexed Job)"""
import os, sys, glob, time
import pyarrow as pa, pyarrow.parquet as pq, pyarrow.compute as pc

SRC = '/mnt/nas/data/quantum/replay/ts-sorted/global_crypto/trades_v1/'
OUT = '/mnt/overflow/massive/crypto_trades_by_coin_v1/'
PACE = float(os.environ.get('PACE_MBPS', '4')) * 1e6


def month_of(i):
    m = 2017 * 12 + 9 + i
    return f'{m // 12}-{m % 12 + 1:02d}'


def run(ym, out):
    y, m = ym.split('-')
    days = sorted(glob.glob(f'{SRC}{y}/{m}/*.parquet'))
    if not days:
        print('no days', ym); return
    writers = {}
    rows = 0
    for f in days:
        t0 = time.time(); sz = os.path.getsize(f); pf = pq.ParquetFile(f)
        parts = {}  # coin -> list of zero-copy slices; one row group sorted at a time keeps the peak near 1x a day (3Gi OOMs 11-02 at 2x)
        for g in range(pf.num_row_groups):
            t = pf.read_row_group(g)
            for c in ('id', 'conditions'):  # source types drift by day: id int64/double/string, conditions int64/string -> string
                x = t.column(c)
                if pa.types.is_floating(x.type): x = pc.cast(x, pa.int64())
                t = t.set_column(t.schema.get_field_index(c), c, pc.cast(x, pa.string()))
            t = t.take(pc.sort_indices(t, sort_keys=[('ticker', 'ascending')]))  # stable: keeps time order within a ticker
            vc = pc.value_counts(t.column('ticker'))  # sorted input -> runs in order of first appearance
            start = 0
            for tk, n in zip(vc.field('values').to_pylist(), vc.field('counts').to_pylist()):
                parts.setdefault(tk.split(':', 1)[-1], []).append(t.slice(start, n)); start += n
            rows += t.num_rows; del t
        for coin, sl in parts.items():
            w = writers.get(coin)
            if w is None:
                d = f'{out}coin={coin}/'; os.makedirs(d, exist_ok=True)
                w = writers[coin] = pq.ParquetWriter(f'{d}{ym}.parquet.tmp', sl[0].schema, compression='zstd')
            w.write_table(pa.concat_tables(sl))
        del parts
        wait = sz / PACE - (time.time() - t0)
        if wait > 0: time.sleep(wait)
    for coin, w in writers.items():
        w.close(); p = f'{out}coin={coin}/{ym}.parquet'; os.replace(p + '.tmp', p)
    print('month', ym, 'days', len(days), 'coins', len(writers), 'rows', rows, flush=True)


if __name__ == '__main__':
    a = sys.argv[1:]
    ym = month_of(int(a[0].split('=')[1])) if a[0].startswith('--index=') else a[0]
    run(ym, a[1] if len(a) > 1 else OUT)
