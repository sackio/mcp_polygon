"""Official open / official close per (ticker, date) from raw SIP trades -> refdata/stock_official_open_close_v1.parquet
(merged from shards in refdata/_shards_official_oc/YYYY-MM-DD.parquet). Asked by tradedesk/PMR 2026-11-04: stock_day_aggs `o` is the
first trade, NOT the opening auction (AAPL 2026-10-01 o 330.00 vs Nasdaq cross 329.60).
Source: /mnt/store/zpolygon/us_stocks_sip/trades_v1/YYYY/MM/YYYY-MM-DD.parquet (server5-local).
official_open  = price of the trade whose conditions are exactly '16' (Market Center Official Open, the listing market's opening
                 cross); official_close = exactly '15' (Market Center Official Close). If several, the largest size wins.
open_cross_size/close_cross_size = size of the paired auction print ('17,...' opening trade / the '15' print itself).
*_exchange = SIP exchange id, *_ts = sip_timestamp UTC. available_at = open_ts / close_ts (exact; the print is public when sent).
Tickers with no '16' print that day (halted, IPO day, no cross) have NaN official_open; same for close.
Usage: stock_official_open_close.py [START END] [--shard i/n]; resumable; `merge` as sole arg merges shards."""
import os, sys, glob, pandas as pd, pyarrow.parquet as pq, pyarrow.compute as pc, pyarrow as pa
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'; SH = R + '_shards_official_oc/'; T = '/mnt/store/zpolygon/us_stocks_sip/trades_v1/'
OUT = R + 'stock_official_open_close_v1.parquet'
COLS = ['ticker', 'conditions', 'exchange', 'price', 'size', 'sip_timestamp']

def days():
    return sorted(os.path.basename(p)[:10] for m in glob.glob(T + '*/*') for p in glob.glob(m + '/*.parquet'))

def one(day):
    f = pq.ParquetFile(T + f'{day[:4]}/{day[5:7]}/{day}.parquet')
    keep = []
    for g in range(f.num_row_groups):            # row-group at a time: a full day is 100M+ rows
        t = f.read_row_group(g, columns=COLS)
        m = pc.match_substring_regex(pc.fill_null(t['conditions'], ''), r'^(15|16)$|^17(,|$)')
        t = t.filter(m)
        if t.num_rows: keep.append(t)
    if not keep: return None
    d = pa.concat_tables(keep).to_pandas()
    d['ts'] = pd.to_datetime(d.sip_timestamp, unit='ns', utc=True)
    d = d.sort_values('size', ascending=False)
    o = d[d.conditions == '16'].drop_duplicates('ticker').set_index('ticker')
    c = d[d.conditions == '15'].drop_duplicates('ticker').set_index('ticker')
    x = d[d.conditions.str.startswith('17')].drop_duplicates('ticker').set_index('ticker')
    r = pd.DataFrame(index=sorted(set(o.index) | set(c.index)))
    r['official_open'] = o.price; r['open_exchange'] = o.exchange; r['open_ts'] = o.ts; r['open_cross_size'] = x['size']
    r['official_close'] = c.price; r['close_exchange'] = c.exchange; r['close_ts'] = c.ts; r['close_cross_size'] = c['size']
    r.index.name = 'ticker'; r = r.reset_index(); r['date'] = pd.Timestamp(day)
    return r

def main():
    os.makedirs(SH, exist_ok=True)
    if sys.argv[1:] == ['merge']:
        d = pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(SH + '*.parquet'))], ignore_index=True)
        d.to_parquet(OUT + '.tmp', index=False); os.replace(OUT + '.tmp', OUT)
        print('merged', len(d), d.date.min(), d.date.max(), 'open_cov', round(d.official_open.notna().mean(), 3)); return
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
        r.to_parquet(p + '.tmp', index=False); os.replace(p + '.tmp', p); print(day, len(r), int(r.official_open.notna().sum()), flush=True)

if __name__ == '__main__':
    main()
