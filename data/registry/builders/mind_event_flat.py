#!/usr/bin/env python3
"""mind_event_v2: mind's extracted events, one row per (event id, ticker), flattened from our own relay dump
mind_events_v1 (OUT of builders/mind_events_dump.py), so books read mind events as an as-of store by name through qf-store
(quantum-navigator ASSIGN 12-11 21:44Z, Ben #quantum-navigator 21:44Z; plan:P20).

  IN   /mnt/overflow/massive/mind_events_v1/date=D.parquet   (subject, payload bytes, first_seen_ns, stream_seq)
  OUT  /mnt/overflow/massive/mind_event_v2/date=D.parquet    D = UTC day of first_seen_ns, same as IN

Only payloads with type == "event" (not article, signal, freshness, world_news). One row per ticker: payload `ticker`, else every
entry of fields.tickers, else one row with ticker null (an event about a company/market without a resolved ticker).
First relay receipt wins when an id repeats. Columns:
  id int64, ticker str|null, event_type str (filing_notice, guidance, m_and_a, analyst_action, earnings_result, ...),
  source, subject, subject_kind, ref_id, title, summary, url, model, extraction_pass str; prompt_version int64;
  occurred_at, observed_at, extracted_at, seen_at timestamp[us, UTC]; horizon_end str; resolvable bool;
  direction, action, metric, form_type str; amount, price, price_target, shares, value float64 (from fields, null when absent
  or not numeric); fields_json str (all fields, exact); relay_received_unix_ns int64 (payload's, else first_seen_ns);
  stream_seq int64.
Idempotent: a day is rewritten only when its IN file is newer than its OUT file. Usage: mind_event_flat.py [--in D] [--out D]"""
import argparse, datetime as dt, glob, json, os
import pyarrow as pa, pyarrow.parquet as pq

S = [('id', pa.int64()), ('ticker', pa.string()), ('event_type', pa.string()), ('source', pa.string()), ('subject', pa.string()),
     ('subject_kind', pa.string()), ('ref_id', pa.string()), ('title', pa.string()), ('summary', pa.string()), ('url', pa.string()),
     ('model', pa.string()), ('extraction_pass', pa.string()), ('prompt_version', pa.int64()),
     ('occurred_at', pa.timestamp('us', 'UTC')), ('observed_at', pa.timestamp('us', 'UTC')), ('extracted_at', pa.timestamp('us', 'UTC')),
     ('seen_at', pa.timestamp('us', 'UTC')), ('horizon_end', pa.string()), ('resolvable', pa.bool_()),
     ('direction', pa.string()), ('action', pa.string()), ('metric', pa.string()), ('form_type', pa.string()),
     ('amount', pa.float64()), ('price', pa.float64()), ('price_target', pa.float64()), ('shares', pa.float64()), ('value', pa.float64()),
     ('fields_json', pa.string()), ('relay_received_unix_ns', pa.int64()), ('stream_seq', pa.int64())]
SCHEMA = pa.schema(S)
NUM = ('amount', 'price', 'price_target', 'shares', 'value')
STR = ('direction', 'action', 'metric', 'form_type')


def ts(v):
    if not v:
        return None
    try:
        t = dt.datetime.fromisoformat(str(v).replace('Z', '+00:00'))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def num(v):
    try:
        x = float(str(v).replace(',', '').replace('$', ''))
        return x if x == x and abs(x) != float('inf') else None
    except (TypeError, ValueError):
        return None


def rows(fp, seen):
    f = pq.ParquetFile(fp)
    for t in f.iter_batches(batch_size=20000, columns=['payload', 'first_seen_ns', 'stream_seq']):   # backfilled days hold one huge row group
        for p, fs, sq in zip(t['payload'].to_pylist(), t['first_seen_ns'].to_pylist(), t['stream_seq'].to_pylist()):
            if not p or not p.startswith(b'{"type": "event"'):
                continue
            d = json.loads(p)
            if d.get('type') != 'event' or d.get('id') is None or d['id'] in seen:
                continue
            seen.add(d['id'])
            fl = d.get('fields') if isinstance(d.get('fields'), dict) else {}
            tks = [d['ticker']] if d.get('ticker') else [x for x in (fl.get('tickers') or []) if isinstance(x, str) and x] or [None]
            base = {'id': int(d['id']), 'event_type': d.get('event_type'), 'source': d.get('source'), 'subject': d.get('subject'),
                    'subject_kind': d.get('subject_kind'), 'ref_id': d.get('ref_id'), 'title': d.get('title'), 'summary': d.get('summary'),
                    'url': d.get('url'), 'model': d.get('model'), 'extraction_pass': d.get('extraction_pass'),
                    'prompt_version': d.get('prompt_version') if isinstance(d.get('prompt_version'), int) else None,
                    'occurred_at': ts(d.get('occurred_at')), 'observed_at': ts(d.get('observed_at')), 'extracted_at': ts(d.get('extracted_at')),
                    'seen_at': ts(d.get('seen_at')), 'horizon_end': None if d.get('horizon_end') is None else str(d['horizon_end']),
                    'resolvable': d.get('resolvable') if isinstance(d.get('resolvable'), bool) else None,
                    'fields_json': json.dumps(fl, sort_keys=True), 'relay_received_unix_ns': int(d.get('relay_received_unix_ns') or fs),
                    'stream_seq': sq}
            for k in STR:
                base[k] = None if fl.get(k) is None else str(fl[k])
            for k in NUM:
                base[k] = num(fl.get(k))
            for tk in dict.fromkeys(tks):
                yield {**base, 'ticker': tk}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--in', dest='inp', default='/mnt/overflow/massive/mind_events_v1')
    ap.add_argument('--out', default='/mnt/overflow/massive/mind_event_v2')
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    seen = set()
    for fp in sorted(glob.glob(f'{a.inp}/date=*.parquet')):
        out = f'{a.out}/{os.path.basename(fp)}'
        fresh = os.path.exists(out) and os.path.getmtime(out) >= os.path.getmtime(fp)
        if fresh:   # still feed the dedup set so a later day never repeats an id first seen here
            seen.update(pq.read_table(out, columns=['id'])['id'].to_pylist())
            continue
        buf, w, n, tmp = [], None, 0, out + '.tmp'
        for r in rows(fp, seen):
            buf.append(r)
            if len(buf) >= 20000:
                w = w or pq.ParquetWriter(tmp, SCHEMA); w.write_table(pa.Table.from_pylist(buf, SCHEMA)); n += len(buf); buf = []
        w = w or pq.ParquetWriter(tmp, SCHEMA)
        w.write_table(pa.Table.from_pylist(buf, SCHEMA)); n += len(buf); w.close()
        os.replace(tmp, out)
        print(os.path.basename(fp), n, flush=True)


if __name__ == '__main__':
    main()
