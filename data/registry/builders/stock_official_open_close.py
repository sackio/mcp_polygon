"""Official open / official close per (ticker, date) from raw SIP trades -> refdata/stock_official_open_close_v1.parquet
(merged from shards in refdata/_shards_official_oc/YYYY-MM-DD.parquet). Asked by tradedesk/PMR 2026-11-04: stock_day_aggs `o` is the
first trade, NOT the opening auction (AAPL 2026-10-01 o 330.00 vs Nasdaq cross 329.60).
Source: /mnt/store/zpolygon/us_stocks_sip/trades_v1/YYYY/MM/YYYY-MM-DD.parquet (server5-local).
Rule and schema are quantum-data's official-oc-v1 (/mnt/server5/zquantum/qf-data/official-oc-v1/YYYY/MM/DD.parquet, 2021+), so the
two union cleanly; this builder covers 2003-2020. open_* = the trade whose conditions LIST CONTAINS 16 (Market Center Official
Open = listing market's opening cross; e.g. '16' or '16,41'), close_* = contains 15 (Official Close). Largest size wins, earliest
participant_timestamp breaks a size tie; n_open/n_close count candidates (88% of tickers have >1 on 2026-10-01: tiny off-venue
cond-16 prints exist, e.g. AAPL exch 11 size 1, so 'first print' is wrong). *_ts_ns = participant_timestamp. NaN price = no print.
Usage: stock_official_open_close.py [START END] [--shard i/n]; resumable; `merge` as sole arg merges shards."""
import os, sys, glob, pandas as pd, pyarrow.parquet as pq, pyarrow.compute as pc, pyarrow as pa
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'; SH = R + '_shards_official_oc/'; T = '/mnt/store/zpolygon/us_stocks_sip/trades_v1/'
OUT = R + 'stock_official_open_close_v1.parquet'
COLS = ['ticker', 'conditions', 'exchange', 'price', 'size', 'participant_timestamp']

def days():
    return sorted(os.path.basename(p)[:10] for m in glob.glob(T + '*/*') for p in glob.glob(m + '/*.parquet'))

def one(day):
    f = pq.ParquetFile(T + f'{day[:4]}/{day[5:7]}/{day}.parquet')
    keep = []
    for g in range(f.num_row_groups):            # row-group at a time: a full day is 100M+ rows
        t = f.read_row_group(g, columns=COLS)
        if not pa.types.is_string(t['conditions'].type):   # some 2003-2006 files store conditions as double (single code or all-null)
            t = t.set_column(1, 'conditions', pc.cast(pc.cast(t['conditions'], pa.int64()), pa.string()))
        t = t.filter(pc.match_substring_regex(pc.fill_null(t['conditions'], ''), r'(^|,)(15|16)(,|$)'))
        if t.num_rows: keep.append(t)
    if not keep: return None
    d = pa.concat_tables(keep).to_pandas()
    c = d.conditions.str.split(',')
    r = None
    for side, code in (('open', '16'), ('close', '15')):
        x = d[c.map(lambda v: code in v)].sort_values(['size', 'participant_timestamp'], ascending=[False, True], kind='stable')
        n = x.groupby('ticker').size()
        x = x.drop_duplicates('ticker').set_index('ticker')
        y = pd.DataFrame({side + '_price': x.price, side + '_exchange': x.exchange, side + '_size': x['size'],
                          side + '_ts_ns': x.participant_timestamp, 'n_' + side: n})
        r = y if r is None else r.join(y, how='outer')
    r.index.name = 'ticker'; r = r.reset_index(); r['date'] = pd.Timestamp(day)
    return r

def main():
    os.makedirs(SH, exist_ok=True)
    if sys.argv[1:] == ['merge']:
        d = pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(SH + '*.parquet'))], ignore_index=True)
        d.to_parquet(OUT + '.tmp', index=False); os.replace(OUT + '.tmp', OUT)
        print('merged', len(d), d.date.min(), d.date.max(), 'open_cov', round(d.open_price.notna().mean(), 3)); return
    a = [x for x in sys.argv[1:] if not x.startswith('--')]; sh = [x for x in sys.argv[1:] if x.startswith('--shard')]
    i, n = (map(int, sh[0].split('=')[1].split('/')) if sh else (0, 1))
    ds = [x for x in days() if not a or a[0] <= x <= a[1]][::-1]    # newest first
    for k, day in enumerate(ds):
        if k % n != i: continue
        p = SH + day + '.parquet'
        if os.path.exists(p): continue
        try: r = one(day)
        except OSError as e: print('SKIP_UNREADABLE', day, str(e)[:80], flush=True); continue
        if r is None: print(day, 'no 15/16 prints', flush=True); continue
        r.to_parquet(p + '.tmp', index=False); os.replace(p + '.tmp', p); print(day, len(r), int(r.open_price.notna().sum()), flush=True)

if __name__ == '__main__':
    main()
