"""stock_open_touch: per ticker-day, the opening touch quote = LAST valid NBBO (bid>0, ask>=bid) with sip_timestamp in (09:30:00, 09:30:15] ET.
This is the quote qf profile 11-09.2 auction_fill_quote(side="open") prices at (thread-tradedesk-115, 2026-11-09).
Source: ts-sorted SIP quotes /mnt/nas/data/quantum/replay/ts-sorted/us_stocks_sip/quotes_v1/YYYY/MM/DD.parquet (timestamp-sorted, so only
the row groups overlapping the window are read; 2015-01-02 onward). Universe per date = every ticker in stock_day_aggs_unadj that date
(all types: stocks, ETFs, ADRs, warrants, ...); a ticker with no valid quote in the window gets a NULL row (n_valid_in_window=0).
Columns: date, ticker, quote_ts_ns (sip_timestamp, UTC ns), bid, ask, bid_size, ask_size, mid, spread_bps = (ask-bid)/mid*1e4 (FULL spread),
n_valid_in_window. available_at = date 09:30:15 ET (the window close). Shards: refdata/_shards_open_touch/YYYY-MM-DD.parquet;
output refdata/stock_open_touch_v1.parquet. Usage: stock_open_touch.py [START END] [--shard i/n] | merge. Resumable (skips existing shards)."""
import os, sys, glob, numpy as np, pandas as pd, pyarrow as pa, pyarrow.parquet as pq
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'; SH = R + '_shards_open_touch/'
Q = os.environ.get('OT_Q', '/mnt/nas/data/quantum/replay/ts-sorted/us_stocks_sip/quotes_v1/')
COLS = ['ticker', 'bid_price', 'ask_price', 'bid_size', 'ask_size', 'sip_timestamp']
def day(d):
    f = f'{Q}{d[:4]}/{d[5:7]}/{d[8:]}.parquet'
    if not os.path.exists(f): return None
    t0 = pd.Timestamp(d + ' 09:30:00', tz='America/New_York').value; t1 = t0 + 15_000_000_000
    pf = pq.ParquetFile(f); m = pf.metadata; ci = m.schema.to_arrow_schema().get_field_index('sip_timestamp'); rgs = []
    for i in range(m.num_row_groups):
        s = m.row_group(i).column(ci).statistics
        if s is None or not s.has_min_max or (s.max > t0 and s.min <= t1): rgs.append(i)
    q = pf.read_row_groups(rgs, columns=COLS).to_pandas() if rgs else pd.DataFrame(columns=COLS)
    q = q[(q.sip_timestamp > t0) & (q.sip_timestamp <= t1) & (q.bid_price > 0) & (q.ask_price >= q.bid_price)]
    q = q.sort_values('sip_timestamp', kind='stable')
    n = q.groupby('ticker').size().rename('n_valid_in_window')
    l = q.groupby('ticker').tail(1).set_index('ticker')
    u = pq.read_table(R + 'stock_day_aggs_unadj.parquet', columns=['ticker'], filters=[('date', '=', d)]).column('ticker').to_pylist()
    o = pd.DataFrame(index=pd.Index(sorted(set(u) | set(l.index)), name='ticker'))
    o = o.join(l.rename(columns={'sip_timestamp': 'quote_ts_ns', 'bid_price': 'bid', 'ask_price': 'ask'})).join(n)
    o['n_valid_in_window'] = o.n_valid_in_window.fillna(0).astype('int32'); o['mid'] = (o.bid + o.ask) / 2
    o['spread_bps'] = (o.ask - o.bid) / o.mid * 1e4; o['quote_ts_ns'] = o.quote_ts_ns.astype('Int64')
    o = o.reset_index(); o.insert(0, 'date', pd.Timestamp(d))
    return o[['date', 'ticker', 'quote_ts_ns', 'bid', 'ask', 'bid_size', 'ask_size', 'mid', 'spread_bps', 'n_valid_in_window']]
if __name__ == '__main__':
    a = [x for x in sys.argv[1:] if not x.startswith('--')]
    if a == ['merge']:   # streamed, one shard at a time, fixed schema (~constant memory)
        S = pa.schema([('date', pa.timestamp('ns')), ('ticker', pa.string()), ('quote_ts_ns', pa.int64()), ('bid', pa.float64()), ('ask', pa.float64()),
                       ('bid_size', pa.float64()), ('ask_size', pa.float64()), ('mid', pa.float64()), ('spread_bps', pa.float64()), ('n_valid_in_window', pa.int32())])
        fs = sorted(glob.glob(SH + '*.parquet')); n = 0; tmp = R + 'stock_open_touch_v1.parquet.part'
        with pq.ParquetWriter(tmp, S, compression='zstd') as w:
            for f in fs:
                t = pq.read_table(f).select(S.names).cast(S); w.write_table(t); n += t.num_rows
        os.replace(tmp, R + 'stock_open_touch_v1.parquet'); print('merged', len(fs), 'days', n, 'rows'); sys.exit()
    os.makedirs(SH, exist_ok=True)
    A, B = (a + ['2015-01-02', str(pd.Timestamp.now(tz='America/New_York').date())])[:2] if len(a) < 2 else a[:2]
    i, n = map(int, sys.argv[sys.argv.index('--shard') + 1].split('/')) if '--shard' in sys.argv else (0, 1)
    ds = [str(x.date()) for x in pd.bdate_range(A, B)][i::n]
    for d in ds:
        out = SH + d + '.parquet'
        if os.path.exists(out): continue
        o = day(d)
        if o is None: continue
        o.to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
        print(d, len(o), 'quoted', int((o.n_valid_in_window > 0).sum()), flush=True)
