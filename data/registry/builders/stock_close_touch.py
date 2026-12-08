"""stock_close_touch: per ticker-day, the closing touch quote = FIRST valid NBBO (bid>0, ask>=bid) with sip_timestamp strictly AFTER the
closing-cross print, as qf_library CostDefaults::auction_touch_quote(cross_ts_ns) (thread-tradedesk-115, 2026-11-13; close twin of stock_open_touch).
Cross print = the largest-size trade carrying condition 8 (Closing Print) in [C-60s, C+120s], C = 16:00:00 ET (13:00:00 on half-days, detected
as: no condition-8 print at all around 16:00). cross_src='print' when found; 'fixed' (cross_ts_ns = C) when the ticker has no condition-8 print
that day. Trades before 2017-01-03 come from the raw flat files (tfile), so 2015-2016 have prints too.
Quote search runs to C+300s; nothing valid by then -> NULL quote. n_valid_in_window = valid quotes in (cross, cross+15s].
Source: ts-sorted SIP /mnt/nas/data/quantum/replay/ts-sorted/us_stocks_sip/{trades_v1,quotes_v1}/YYYY/MM/DD.parquet, only the row groups
overlapping the windows. Universe per date = every ticker in stock_day_aggs_unadj that date (plus any quoted). Columns: date, ticker,
quote_ts_ns, bid, ask, bid_size, ask_size, mid, spread_bps (FULL, (ask-bid)/mid*1e4), n_valid_in_window, cross_ts_ns, cross_src,
pre_cross_ts_ns/bid/ask/spread_bps = LAST valid NBBO in (cross-60s, cross) and <= C (added 2026-11-22, quantum-data: the post-cross first quote is
teardown on large caps, mean 59 bp vs 1.6 bp pre-cross; cost paths should read pre_cross_*). hs_ok = n_valid_in_window>=5 and quote lag <=1s (quantum-navigator 11-22). NULL on dates built before 11-22 until backfilled.
Shards refdata/_shards_close_touch/YYYY-MM-DD.parquet; output refdata/stock_close_touch_v1.parquet.
Usage: stock_close_touch.py [START END] [--shard i/n] | merge [--clean]. Resumable (skips existing shards). merge is incremental (shard dates\nreplace the same dates in the output). Daily: stock_close_touch.py <today-7d> <today> && stock_close_touch.py merge --clean."""
import os, sys, glob, numpy as np, pandas as pd, pyarrow as pa, pyarrow.parquet as pq
R = os.environ.get('CT_R', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'); SH = R + '_shards_close_touch/'   # CT_R: test dir
B = os.environ.get('CT_B', '/mnt/nas/data/quantum/replay/ts-sorted/us_stocks_sip/')
# Before the ts-sorted trades start (2017-01-03) read Massive's raw flat-file trades (server5 /mnt/store/zpolygon, vendor order, 2003-09-10+;
# navigator 12-08: Ben "only backfill what we truly cannot get from Massive"). Only the row filter differs: raw rows are not ts-ordered.
RAW = os.environ.get('CT_RAW', '/mnt/store/zpolygon/us_stocks_sip/trades_v1/'); TS0 = '2017-01-03'
def tfile(d): return B + f'trades_v1/{d[:4]}/{d[5:7]}/{d[8:]}.parquet' if d >= TS0 else RAW + f'{d[:4]}/{d[5:7]}/{d}.parquet'
QC = ['ticker', 'bid_price', 'ask_price', 'bid_size', 'ask_size', 'sip_timestamp']
S = 1_000_000_000; PRE = 60   # s of lookback for the pre-cross quote
PC = ['pre_cross_ts_ns', 'pre_cross_bid', 'pre_cross_ask', 'pre_cross_spread_bps', 'hs_ok']
# Pacing for reads off server4's db pool (system 11-13: <=4 MB/s, pause 09:15-16:05 ET weekdays, stop on any read error). CT_PACE_MBPS unset = no pacing.
PACE = float(os.environ.get('CT_PACE_MBPS', '0')); RD = [0]
def throttle(t0):
    import time
    if PACE > 0:
        w = RD[0] / (PACE * 1e6) - (time.time() - t0)
        if w > 0: time.sleep(w)
    RD[0] = 0
    if PACE > 0:
        while True:
            n = pd.Timestamp.now(tz='America/New_York'); hm = n.hour * 100 + n.minute
            if n.weekday() < 5 and 915 <= hm < 1605: time.sleep(60)
            else: break

def rows(f, cols, lo, hi):
    pf = pq.ParquetFile(f); m = pf.metadata; ci = m.schema.to_arrow_schema().get_field_index('sip_timestamp'); rgs = []
    for i in range(m.num_row_groups):
        s = m.row_group(i).column(ci).statistics
        if s is None or not s.has_min_max or (s.max > lo and s.min <= hi): rgs.append(i)
    cix = [m.schema.to_arrow_schema().get_field_index(c) for c in cols]
    RD[0] += sum(m.row_group(i).column(j).total_compressed_size for i in rgs for j in cix)
    import pyarrow.compute as pc   # filter each row group in Arrow before pandas: a raw (vendor-order) day spans every row group
    ts = [pf.read_row_group(i, columns=cols) for i in rgs]
    ts = [x.filter(pc.and_(pc.greater(x['sip_timestamp'], lo), pc.less_equal(x['sip_timestamp'], hi))) for x in ts]
    return pa.concat_tables(ts).to_pandas() if ts else pd.DataFrame(columns=cols)

def crosses(f, C):
    t = rows(f, ['ticker', 'conditions', 'size', 'sip_timestamp'], C - 60 * S, C + 120 * S)
    t = t[t.conditions.fillna('').str.contains(r'(?:^|,)8(?:,|$)')]
    if t.empty: return None
    t = t.sort_values(['size', 'sip_timestamp'], ascending=[False, True], kind='stable')
    return t.groupby('ticker').sip_timestamp.first()

def day(d):
    p = f'{d[:4]}/{d[5:7]}/{d[8:]}.parquet'; fq = B + 'quotes_v1/' + p; ft = tfile(d)
    if not os.path.exists(fq): return None
    C = pd.Timestamp(d + ' 16:00:00', tz='America/New_York').value; cx = None
    if not os.path.exists(ft):   # a missing trades file is a mount/move problem, not 'no prints' (raw covers 2003-09-10..)
        raise FileNotFoundError(ft + ' (quotes present, trades missing: refusing to fall back to a fixed cross)')
    if os.path.exists(ft):
        cx = crosses(ft, C)
        if cx is None:
            C13 = pd.Timestamp(d + ' 13:00:00', tz='America/New_York').value; cx = crosses(ft, C13)
            if cx is not None: C = C13
    u = [x for x in pq.read_table(R + 'stock_day_aggs_unadj.parquet', columns=['ticker'], filters=[('date', '=', d)]).column('ticker').to_pylist() if x]
    lo = int(cx.min()) if cx is not None and len(cx) else C
    q = rows(fq, QC, min(lo, C) - PRE * S, C + 300 * S)
    q = q[q.ticker.notna() & (q.bid_price > 0) & (q.ask_price >= q.bid_price) & np.isfinite(q.bid_price) & np.isfinite(q.ask_price)].sort_values('sip_timestamp', kind='stable')
    o = pd.DataFrame(index=pd.Index(sorted(set(u) | set(q.ticker.unique())), name='ticker'))
    # nullable Int64 end to end (quantum-navigator 12-08, closecross4): a float64 pass through NaN rounded ns ts by up to +-128 ns
    o['cross_ts_ns'] = cx.astype('Int64').reindex(o.index) if cx is not None else pd.array([pd.NA] * len(o), dtype='Int64')
    o['cross_src'] = np.where(o.cross_ts_ns.notna(), 'print', 'fixed'); o['cross_ts_ns'] = o.cross_ts_ns.fillna(C).astype('int64')
    q = q.join(o.cross_ts_ns, on='ticker')
    pre = q[(q.sip_timestamp < q.cross_ts_ns) & (q.sip_timestamp <= C) & (q.sip_timestamp > q.cross_ts_ns - PRE * S)].groupby('ticker').tail(1).set_index('ticker')   # last valid NBBO strictly before the cross and <= C (quantum-data 11-22; a quote stamped AT the print is already teardown: AAPL 11-20 17 bp at +1.636s, 0 bp at -0.09s)
    pre = pd.DataFrame({'pre_cross_ts_ns': pre.sip_timestamp, 'pre_cross_bid': pre.bid_price, 'pre_cross_ask': pre.ask_price})
    q = q[q.sip_timestamp > q.cross_ts_ns]
    n = q[q.sip_timestamp <= q.cross_ts_ns + 15 * S].groupby('ticker').size().rename('n_valid_in_window')
    f1 = q.groupby('ticker').head(1).set_index('ticker').drop(columns='cross_ts_ns')
    o = o.join(f1.rename(columns={'sip_timestamp': 'quote_ts_ns', 'bid_price': 'bid', 'ask_price': 'ask'})).join(n)
    o['n_valid_in_window'] = o.n_valid_in_window.fillna(0).astype('int32'); o['mid'] = (o.bid + o.ask) / 2
    o['spread_bps'] = (o.ask - o.bid) / o.mid * 1e4; o['quote_ts_ns'] = o.quote_ts_ns.astype('Int64')
    o = o.join(pre); o['pre_cross_ts_ns'] = o.pre_cross_ts_ns.astype('Int64')
    o['pre_cross_spread_bps'] = (o.pre_cross_ask - o.pre_cross_bid) / ((o.pre_cross_ask + o.pre_cross_bid) / 2) * 1e4
    o['hs_ok'] = (o.n_valid_in_window >= 5) & ((o.quote_ts_ns - o.cross_ts_ns) <= S).fillna(False).astype(bool)   # quantum-navigator 11-22 ruling
    o = o.reset_index(); o.insert(0, 'date', pd.Timestamp(d))
    return o[['date', 'ticker', 'quote_ts_ns', 'bid', 'ask', 'bid_size', 'ask_size', 'mid', 'spread_bps', 'n_valid_in_window', 'cross_ts_ns', 'cross_src'] + PC]

if __name__ == '__main__':
    a = [x for x in sys.argv[1:] if not x.startswith('--')]
    if a == ['merge']:   # streamed, one shard at a time, fixed schema (~constant memory). INCREMENTAL: keeps every date already in the
        # output that no shard replaces, then appends the shards; --clean deletes the merged shards after the new file is in place.
        SC = pa.schema([('date', pa.timestamp('ns')), ('ticker', pa.string()), ('quote_ts_ns', pa.int64()), ('bid', pa.float64()), ('ask', pa.float64()),
                        ('bid_size', pa.float64()), ('ask_size', pa.float64()), ('mid', pa.float64()), ('spread_bps', pa.float64()),
                        ('n_valid_in_window', pa.int32()), ('cross_ts_ns', pa.int64()), ('cross_src', pa.string()),
                        ('pre_cross_ts_ns', pa.int64()), ('pre_cross_bid', pa.float64()), ('pre_cross_ask', pa.float64()), ('pre_cross_spread_bps', pa.float64()), ('hs_ok', pa.bool_()),
                        ('landed_at', pa.timestamp('ns', tz='UTC')), ('available_at', pa.timestamp('ns', tz='UTC'))])
        import pyarrow.compute as pc
        OUT = R + 'stock_close_touch_v1.parquet'; fs = sorted(glob.glob(SH + '*.parquet')); n = 0; tmp = OUT + '.part'
        sd = pa.array([pd.Timestamp(os.path.basename(f)[:10]) for f in fs], pa.timestamp('ns'))
        # landed_at (quantum-reviewer@8823a2a 12-06): the first time a date was readable in OUT. A date already in OUT keeps its
        # stamp (null = landed before stamping began, gated by the modelled release); a NEW date gets L = merge start + LAND_MARGIN,
        # and the file is renamed only if the write finished before L, so the stamp is never earlier than the row was readable.
        L = pd.Timestamp.now(tz='UTC') + pd.Timedelta(minutes=int(os.environ.get('CT_LAND_MARGIN_MIN', '30')))
        have = {}
        if os.path.exists(OUT) and fs:   # no shards: nothing replaced, no stamps needed (a full-column read would not fit 2Gi)
            hc = pq.read_schema(OUT).names
            h = pq.read_table(OUT, columns=['date'] + (['landed_at'] if 'landed_at' in hc else []),   # only the dates being replaced (2Gi job)
                              filters=[('date', 'in', [pd.Timestamp(os.path.basename(f)[:10]) for f in fs])] if fs else None).to_pandas()
            have = (h.groupby('date').landed_at.min() if 'landed_at' in h else h.drop_duplicates('date').set_index('date').assign(landed_at=pd.NaT).landed_at).to_dict()
        # available_at (navigator 8dc67283 12-06): the OBSERVED landing where landed_at is set; otherwise (dates landed before stamping
        # began) the MODELLED release, next XNYS session after the row date at 18:00 ET (quantum-reviewer@8823a2a). Recomputed every merge.
        sys.path.insert(0, os.environ.get('CT_REG', os.path.dirname(os.path.dirname(os.path.abspath(__file__))))); import visible as V
        REL = {'calendar': 'XNYS', 'bdays': 1, 'at': '18:00:00'}
        def avail(t):
            d = t['date'].to_pandas(); la = t['landed_at'].to_pandas()
            mod = (V._sessions_after(d.dt.normalize(), REL) + pd.Timedelta(hours=18)).dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC')
            av = pd.to_datetime(la, utc=True).where(la.notna(), mod)
            return t.set_column(t.schema.get_field_index('available_at'), 'available_at', pa.array(av, pa.timestamp('ns', tz='UTC')))
        with pq.ParquetWriter(tmp, SC, compression='zstd') as w:
            if os.path.exists(OUT):
                pf = pq.ParquetFile(OUT)
                for i in range(pf.num_row_groups):
                    t = pf.read_row_group(i)
                    for c in SC.names:
                        if c not in t.column_names: t = t.append_column(c, pa.nulls(t.num_rows, SC.field(c).type))
                    t = t.select(SC.names).cast(SC); t = t.filter(pc.invert(pc.is_in(t['date'], value_set=sd)))
                    if t.num_rows: w.write_table(avail(t)); n += t.num_rows
            for f in fs:
                t = pq.read_table(f); fd = pd.Timestamp(os.path.basename(f)[:10])
                if 'landed_at' in t.column_names: t = t.drop(['landed_at'])
                lv = have[fd] if fd in have else L
                t = t.append_column('landed_at', pa.array([None if pd.isna(lv) else lv] * t.num_rows, pa.timestamp('ns', tz='UTC')))
                for c in SC.names:
                    if c not in t.column_names: t = t.append_column(c, pa.nulls(t.num_rows, SC.field(c).type))
                t = t.select(SC.names).cast(SC); w.write_table(avail(t)); n += t.num_rows
        if pd.Timestamp.now(tz='UTC') >= L:   # the stamp would be earlier than the file became readable: keep the old file
            os.remove(tmp); print('LANDING-STAMP-EXPIRED: write finished after L', L, '- raise CT_LAND_MARGIN_MIN; old file kept', flush=True); sys.exit(4)
        os.replace(tmp, OUT); print('merged', len(fs), 'shards', n, 'rows total; new dates landed_at', L, flush=True)
        if '--clean' in sys.argv:
            for f in fs: os.remove(f)
            print('cleaned', len(fs), 'shards')
        sys.exit()
    os.makedirs(SH, exist_ok=True)
    A, Z = (a + ['2015-01-02', str(pd.Timestamp.now(tz='America/New_York').date())])[:2] if len(a) < 2 else a[:2]
    i, k = map(int, sys.argv[sys.argv.index('--shard') + 1].split('/')) if '--shard' in sys.argv else (0, 1)
    import time
    for d in [str(x.date()) for x in pd.bdate_range(A, Z)][i::k]:
        out = SH + d + '.parquet'
        if os.path.exists(out): continue
        t0 = time.time()
        try: o = day(d)
        except OSError as ex:   # EIO on the degraded s4 pool: stop, never retry (system 11-13)
            print('READ-ERROR', d, repr(ex), flush=True); sys.exit(3)
        throttle(t0)
        if o is None: continue
        o.to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
        print(d, len(o), 'quoted', int(o.quote_ts_ns.notna().sum()), 'print', int((o.cross_src == 'print').sum()), flush=True)
