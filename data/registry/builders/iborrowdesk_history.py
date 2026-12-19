"""iborrowdesk_history: free per-ticker IBKR borrow history from iBorrowDesk (https://www.iborrowdesk.com/api/ticker/<T>; the bare
iborrowdesk.com host returns an empty reply). Ben 11-13 17:17 declined the paid history; quantum-navigator 11-13 owns the ask.
The API serves only a TRAILING ~1 YEAR of daily rows per ticker (GME 11-13: 2025-11-14..2026-11-12), so the weekly re-pull APPENDS and the
history grows past that window from 2026-11-13 on. Never deletes rows: an upsert on (ticker, date), newest pull wins.
Universe: ticker files given as args (one ticker per line, '#' comments) + the liquid-1000 (top 1000 common names by 20-session median
dollar volume on the latest stock_day_aggs_unadj date). Throttled to one request per IBD_SLEEP seconds (default 2.5), generic User-Agent.
Out refdata/iborrowdesk_daily_v1.parquet: ticker, date, fee, rebate, available, open_*/high_*/low_* (fee, rebate, available), pulled_at,
available_at = date 23:59 ET (a daily row aggregates the whole day: use it for decisions after that day's close), first_seen_at = the
earliest pull that held the row (kept across re-pulls; rows dated <= 2026-11-13 carry 2026-11-16 06:45 ET, the file's last write before the
11-30 restart). A forward record that must use only what we had at the time filters first_seen_at <= decision time (quantum-lab 11-30).
Rate limit: the site answers HTTP 444 (nginx drop) after ~500 requests at 2.5 s spacing (11-13); the block had lifted ~5 h later.
On 10 consecutive errors the pull STOPS, saves what it has and exits 2. --skip-have skips tickers already pulled in the last 6 days (resume).
Usage: iborrowdesk_history.py [tickers.txt ...] [--no-liquid] [--skip-have]"""
import gzip, os, sys, time, json, urllib.request, urllib.error, pandas as pd, pyarrow.parquet as pq
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'; O = R + 'iborrowdesk_daily_v1.parquet'
UA = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36'
SLEEP = float(os.environ.get('IBD_SLEEP', '2.5'))

def liquid1000():
    t = pq.read_table(R + 'stock_day_aggs_unadj.parquet', columns=['date', 'ticker', 'c', 'v'], filters=[('date', '>=', str((pd.Timestamp.now() - pd.Timedelta(days=45)).date()))]).to_pandas()
    t = t[t.ticker.notna() & t.ticker.str.fullmatch(r'[A-Z]{1,5}')]
    t['dv'] = t.c * t.v; last = sorted(t.date.unique())[-20:]
    return t[t.date.isin(last)].groupby('ticker').dv.median().nlargest(1000).index.tolist()

def fetch(tk):
    rq = urllib.request.Request(f'https://www.iborrowdesk.com/api/ticker/{tk}', headers={'User-Agent': UA, 'Accept': 'application/json'})
    with urllib.request.urlopen(rq, timeout=30) as r: b = r.read()
    return json.loads(gzip.decompress(b) if b[:2] == b'\x1f\x8b' else b)   # the site sends gzip unasked since ~12-18

if __name__ == '__main__':
    files = [a for a in sys.argv[1:] if not a.startswith('--')]; tks = []
    for f in files: tks += [l.split('#')[0].strip().upper() for l in open(f) if l.split('#')[0].strip()]
    if '--no-liquid' not in sys.argv: tks += liquid1000()
    tks = list(dict.fromkeys(tks))
    if '--skip-have' in sys.argv and os.path.exists(O):
        h = pd.read_parquet(O, columns=['ticker', 'pulled_at']); have = set(h[h.pulled_at >= pd.Timestamp.now('UTC') - pd.Timedelta(days=6)].ticker)
        tks = [t for t in tks if t not in have]
    now = pd.Timestamp.now('UTC'); rows = []; miss = []; err = 0; stopped = False
    print('tickers', len(tks), flush=True)
    for i, tk in enumerate(tks):
        try:
            d = fetch(tk); dl = d.get('daily') or []
            if not dl: miss.append(tk)
            for x in dl: x['ticker'] = tk; rows.append(x)
            err = 0
        except urllib.error.HTTPError as ex:
            miss.append(tk); err = err + 1 if ex.code != 404 else 0   # 404 = unknown ticker, not throttling
            if ex.code != 404: print('ERR', tk, repr(ex)[:120], flush=True)
            if err >= 10: print('STOP: 10 consecutive errors (throttled or blocked)', flush=True); stopped = True; break
        except Exception as ex:
            miss.append(tk); err += 1; print('ERR', tk, repr(ex)[:120], flush=True)
            if err >= 10: print('STOP: 10 consecutive errors (throttled or blocked)', flush=True); stopped = True; break
        if i % 100 == 99: print(i + 1, 'done', len(rows), 'rows', flush=True)
        time.sleep(SLEEP)
    n = pd.DataFrame(rows)
    if len(n):
        n['date'] = pd.to_datetime(n.date); n['pulled_at'] = now; n['first_seen_at'] = now
        n['available_at'] = (n.date + pd.Timedelta(hours=23, minutes=59)).dt.tz_localize('America/New_York')
        for c in [c for c in n.columns if c not in ('ticker', 'date', 'pulled_at', 'available_at', 'first_seen_at')]: n[c] = pd.to_numeric(n[c], errors='coerce')
        o = pd.read_parquet(O) if os.path.exists(O) else None
        if o is not None and 'first_seen_at' not in o:
            o['first_seen_at'] = o.pulled_at.where(o.date > '2026-11-13', pd.Timestamp('2026-11-16 06:45', tz='America/New_York').tz_convert('UTC'))
        a = pd.concat([o, n], ignore_index=True) if o is not None else n
        a['first_seen_at'] = a.groupby(['ticker', 'date']).first_seen_at.transform('min')
        a = a.sort_values('pulled_at').drop_duplicates(['ticker', 'date'], keep='last').sort_values(['ticker', 'date']).reset_index(drop=True)
        a.to_parquet(O + '.part', index=False); os.replace(O + '.part', O)
        print('iborrowdesk', len(a), 'rows', a.ticker.nunique(), 'tickers', a.date.min().date(), a.date.max().date(), 'no-data', len(miss), flush=True)
    else: print('no rows; no-data', len(miss))
    sys.exit(2 if stopped else 0)
