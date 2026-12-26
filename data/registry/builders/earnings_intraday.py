#!/usr/bin/env python3
"""earnings_release_arrivals_today_v1: the last DAYS report days of earnings_release_arrivals_v1, rebuilt every 15 min 06:00-22:15 ET right after
sec_filing_events.py --today (quantum-data a4714065, massive/p1g9). plan:P20
Same rules and code as the daily file (earnings_release_first_time.join, then earnings_release_arrivals.build), only the inputs are newer:
  8-K 2.02   sec_filing_events_v2 + sec_filing_events_today_v1
  Benzinga   benzinga_news_headlines_v2 + benzinga_news_headlines_firstseen_v1 (polled every 5 min)
  wires      the daily file's wire columns + mind.events.article.* on the mind relay stream (same published_at / ingested_at as mind's table;
             12-21..22: every daily-file item found, both times equal), kept in _state/wire_items_today.parquet and read on from the last sequence.
The main files are not written. A reader takes main + today; for a report_date in the today file its rows are the newer build.
Usage: earnings_intraday.py [--out DIR] [--now ISO]   (--now: tests, drops every input published or taken later)"""
import argparse, time, asyncio, glob, json, os, sys
import pandas as pd, pyarrow as pa, pyarrow.parquet as pq
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import earnings_release_first_time as F, earnings_release_arrivals as A
sys.path.insert(0, '/mnt/nas/data/code/forks/mcp_polygon/.cache/pylib/nats-py-2.14.0')
URL = os.environ.get('MIND_RELAY_NATS', 'nats://192.168.1.42:4223'); DAYS = 5
WIRES = ('globenewswire', 'prnewswire', 'businesswire'); WC = ['source', 'published_at', 'ingested_at', 'title', 'tk', 'seq']


async def wire_items(first_seq, since_ns):
    """(wire items after first_seq, last sequence read). first_seq None = start at since_ns."""
    import nats
    from nats.js.api import ConsumerConfig, DeliverPolicy, AckPolicy
    nc = await nats.connect(URL, connect_timeout=10); js = nc.jetstream(timeout=15)
    try:
        st = (await js.stream_info('MIND_EVENTS')).state; last = st.last_seq
        a = max(first_seq or 0, st.first_seq)
        if first_seq is None:
            b = last + 1
            while a < b:
                m = (a + b) // 2
                try: t = int((await js.get_msg('MIND_EVENTS', seq=m)).time.timestamp() * 1e9)
                except Exception: a = m + 1; continue
                if t < since_ns: a = m + 1
                else: b = m
        if a > last: return [], last
        sub = await js.pull_subscribe('mind.events.article.*', durable=None, stream='MIND_EVENTS', config=ConsumerConfig(
            deliver_policy=DeliverPolicy.BY_START_SEQUENCE, opt_start_seq=a, ack_policy=AckPolicy.NONE, inactive_threshold=60.0))
        left = (await sub.consumer_info()).num_pending; rows = []
        while left > 0:
            msgs = await sub.fetch(min(2000, left), timeout=20); left -= len(msgs)
            for m in msgs:
                if not any(w.encode() in m.data for w in WIRES): continue
                j = json.loads(m.data)
                if j.get('source') in WIRES and j.get('tickers') and j.get('published_at'):
                    rows.append((j['source'], j['published_at'], j['ingested_at'], j['title'], ','.join(j['tickers']), m.metadata.sequence.stream))
        await sub.unsubscribe(); return rows, last
    finally:
        await nc.close()


def main():
    ap = argparse.ArgumentParser(); ap.add_argument('--out', default=F.D.rstrip('/')); ap.add_argument('--now'); a = ap.parse_args()
    now = pd.Timestamp(a.now, tz=None if a.now and ('Z' in a.now or '+' in a.now) else 'UTC') if a.now else pd.Timestamp.now('UTC')
    since = (now.tz_convert(F.NY).normalize() - pd.Timedelta(days=DAYS)); day0 = since.strftime('%Y-%m-%d'); s_utc = since.tz_convert('UTC')
    # 8-Ks: today file wins on an accession both hold
    c = ['form', 'items', 'acceptanceDateTime', 'filedDate', 'tickers', 'cik', 'accession']
    e = pq.read_table(F.D + 'sec_filing_events_v2.parquet', columns=c, filters=[('filedDate', '>=', since.tz_localize(None))]).to_pandas()
    tf = a.out + '/sec_filing_events_today_v1.parquet'
    if os.path.exists(tf): e = pd.concat([e, pd.read_parquet(tf, columns=c)], ignore_index=True).drop_duplicates(['accession', 'form'], keep='last')
    # Benzinga: v2 is topped up daily, firstseen every 5 min
    fs = [pd.read_parquet(f, columns=['published_at', 'title', 'tickers', 'channels', 'landed_at']) for f in sorted(glob.glob(F.D + 'benzinga_news_headlines_firstseen_v1/2*.parquet'))[-DAYS - 2:]]
    b = pd.concat(fs, ignore_index=True); b = b[(b.published_at >= s_utc) & (b.landed_at <= now)].drop(columns='landed_at')
    # wires: state holds the items of the last DAYS days
    sf = a.out + '/_state/wire_items_today.parquet'; os.makedirs(os.path.dirname(sf), exist_ok=True)
    old = pd.read_parquet(sf) if os.path.exists(sf) else None
    for k in range(3):   # a busy relay can time out one request (12-25 20:45); each try starts over from the saved sequence
        try: rows, last = asyncio.run(wire_items(None if old is None else int(old.seq.max()) + 1, int(s_utc.value))); break
        except TimeoutError as x:   # nats' and asyncio's own
            print(f'wire items: try {k + 1} timed out ({x!r})', flush=True)
            if k == 2: raise
            time.sleep(5)
    w = pd.DataFrame(rows + [(None, None, None, None, None, last)], columns=WC)   # the last row only carries the sequence read up to
    if old is not None: w = pd.concat([old[old.source.notna()], w], ignore_index=True)
    w = w[w.source.isna() | (pd.to_datetime(w.published_at, utc=True, format='ISO8601') >= s_utc)]
    w.to_parquet(sf + '.tmp', index=False); os.replace(sf + '.tmp', sf); w = w[w.source.notna()]
    if a.now:
        e = e[pd.to_datetime(e.acceptanceDateTime, utc=True) <= now]; w = w[pd.to_datetime(w.ingested_at, utc=True, format='ISO8601') <= now]
    b2 = F.benzinga(s_utc, b); b2 = b2[b2.bz_first_at <= now]
    d = F.join(F.sec202(e), b2, F.wire_first(w[WC[:5]]), since=day0); d = d[d.report_date >= day0].reset_index(drop=True)
    if not len(d): print('rows 0 since', day0); return
    v = A.build(d, e.drop_duplicates('accession').set_index('accession')['filedDate'])
    v = v[v.available_at <= now]   # an 8-K held overnight becomes readable at 06:10 ET; it joins the file then
    out = a.out + '/earnings_release_arrivals_today_v1.parquet'; sc = pq.read_schema(F.D + 'earnings_release_arrivals_v1.parquet').remove_metadata()
    pq.write_table(pa.Table.from_pandas(v[sc.names], schema=sc, preserve_index=False), out + '.tmp'); os.replace(out + '.tmp', out)   # typed as the daily file, also when a column is all null
    print('today rows', len(v), 'keys', len(d), 'since', day0, 'newest available_at', v.available_at.max(), 'wire items', len(w))


if __name__ == '__main__':
    main()
