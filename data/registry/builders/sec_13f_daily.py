#!/usr/bin/env python3
"""13F-HR and 13F-HR/A filed since --start, from EDGAR's index, ahead of the SEC's quarterly bulk data sets
(thread-tradedesk-105 11-21, books f13long agents295-b, f13unwind agents215-c).

Output: refdata/sec_13f_holdings/daily_<YYYY-MM>_form13f.parquet, one file per acceptance month, the same columns as
sec_13f_holdings.py's bulk files: accession, manager_cik, manager_name, submission_type, filed, period_of_report,
issuer, title_class, cusip, value_usd, shares, share_type, put_call, discretion, available_at.
  available_at = the filing's EDGAR ACCEPTANCE-DATETIME (ET -> UTC). The bulk files use FILING_DATE 23:59 ET instead.
  filed        = the acceptance date (midnight, naive, as in the bulk files).
  value_usd    = VALUE as reported (dollars; every filing here is after 2023-01-03).
Accessions already in a bulk file are dropped, so a reader that globs the directory sees each filing once once the
SEC publishes the bulk set covering these months. Amendments are separate rows (dedupe on accession), as in bulk.

Steps:
  fetch     list filings from full-index/<YYYY>/QTR<n>/form.idx, download each <accession>.txt not yet cached, parse
            it to .cache/sec_13f_daily/<accession>.parquet (zero rows = a filing with no information table).
            --shard=i/n splits by accession for parallel pods. SEC fair access: <= --rps requests/s per process.
  assemble  rebuild the monthly output files from the cache.
Usage: sec_13f_daily.py [fetch|assemble|all] [--start 2026-09-01] [--shard 0/1] [--rps 4]
"""
import argparse, datetime as dt, glob, hashlib, io, os, re, sys, time, zlib
import pandas as pd
import requests
import xml.etree.ElementTree as ET
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _edgar_calendar import open_on_or_after

REPO = '/mnt/nas/data/code/forks/mcp_polygon'
OUT = os.path.join(REPO, 'data/refdata/sec_13f_holdings')
CACHE = os.path.join(REPO, '.cache/sec_13f_daily')
H = {'User-Agent': 'ben@sack.io research'}
FORMS = ('13F-HR', '13F-HR/A')
COLS = ['accession', 'manager_cik', 'manager_name', 'submission_type', 'filed', 'period_of_report', 'issuer',
        'title_class', 'cusip', 'value_usd', 'shares', 'share_type', 'put_call', 'discretion', 'available_at']
_last = [0.0]


def get(url, rps):
    for a in range(4):
        w = 1.0 / rps - (time.time() - _last[0])
        if w > 0:
            time.sleep(w)
        _last[0] = time.time()
        r = requests.get(url, headers=H, timeout=300)
        if r.status_code == 200:
            return r
        if r.status_code in (403, 429):   # SEC fair-access block (per public IP, shared by the whole LAN): back off hard
            time.sleep(120 * (a + 1)); continue
        if r.status_code in (500, 502, 503):
            time.sleep(10 * (a + 1)); continue
        r.raise_for_status()
    raise Blocked(f'{url}: HTTP {r.status_code}') if r.status_code in (403, 429) else RuntimeError(f'{url}: HTTP {r.status_code}')


class Blocked(RuntimeError):
    pass


def listing(start, rps):
    s = dt.date.fromisoformat(start); today = dt.date.today(); out = []
    y, q = s.year, (s.month - 1) // 3 + 1
    while open_on_or_after(dt.date(y, q * 3 - 2, 1)) < today:   # SEC posts a quarter's index the night after its first open day
        txt = get(f'https://www.sec.gov/Archives/edgar/full-index/{y}/QTR{q}/form.idx', rps).text
        for l in txt.splitlines():
            f = l.split()
            if len(f) >= 5 and f[0] in FORMS and re.fullmatch(r'\d{4}-\d\d-\d\d', f[-2]) and f[-2] >= start:
                out.append((f[-1], f[0]))
        y, q = (y + 1, 1) if q == 4 else (y, q + 1)
    return sorted(set(out))


def _ln(e):
    return e.tag.rsplit('}', 1)[-1]


def x(el, name):
    """Text of the first descendant whose local name is `name` (13F XML uses several namespace prefixes)."""
    r = next((e for e in el.iter() if _ln(e) == name), None)
    return r.text.strip() if r is not None and r.text else None


def parse(txt):
    acc = re.search(r'ACCESSION NUMBER:\s*(\S+)', txt)[1]
    cik = int(re.search(r'CENTRAL INDEX KEY:\s*(\d+)', txt)[1])
    acc_t = re.search(r'<ACCEPTANCE-DATETIME>(\d{14})', txt)[1]
    docs = re.findall(r'<DOCUMENT>\s*<TYPE>([^\n]+)\n(.*?)</DOCUMENT>', txt, re.S)
    xml = lambda body: ET.fromstring(re.search(r'<XML>\s*(.*?)\s*</XML>', body, re.S)[1].encode())
    cover = next((xml(b) for t, b in docs if t.strip().startswith('13F-HR') and '<XML>' in b), None)
    info = next((xml(b) for t, b in docs if t.strip() == 'INFORMATION TABLE' and '<XML>' in b), None)
    acc_ts = pd.Timestamp(dt.datetime.strptime(acc_t, '%Y%m%d%H%M%S')).tz_localize('America/New_York').tz_convert('UTC')
    period = x(cover, 'periodOfReport') if cover is not None else None
    base = {'accession': acc, 'manager_cik': cik,
            'manager_name': x(cover, 'name') if cover is not None else None,
            'submission_type': (x(cover, 'submissionType') if cover is not None else None) or
                               re.search(r'CONFORMED SUBMISSION TYPE:\s*(\S+)', txt)[1],
            'filed': pd.Timestamp(acc_ts.tz_convert('America/New_York').date()),
            'period_of_report': pd.to_datetime(period, format='%m-%d-%Y', errors='coerce'), 'available_at': acc_ts}
    rows = []
    if info is not None:
        for t in (e for e in info.iter() if _ln(e) == 'infoTable'):
            rows.append({**base, 'issuer': x(t, 'nameOfIssuer'), 'title_class': x(t, 'titleOfClass'), 'cusip': x(t, 'cusip'),
                         'value_usd': x(t, 'value'), 'shares': x(t, 'sshPrnamt'), 'share_type': x(t, 'sshPrnamtType'),
                         'put_call': x(t, 'putCall'), 'discretion': x(t, 'investmentDiscretion')})
    d = pd.DataFrame(rows, columns=COLS)
    if d.empty:
        d = pd.DataFrame([{**base}], columns=COLS).iloc[:0]
    d['value_usd'] = pd.to_numeric(d.value_usd, errors='coerce').round().astype('Int64')   # int64 as in bulk; null if unparsable
    d['shares'] = pd.to_numeric(d.shares, errors='coerce').round().astype('Int64')
    d['manager_cik'] = d.manager_cik.astype('int64')
    d['filed'] = pd.to_datetime(d.filed); d['period_of_report'] = pd.to_datetime(d.period_of_report)
    d['available_at'] = pd.to_datetime(d.available_at, utc=True)
    return acc, d, base


def fetch(a):
    os.makedirs(CACHE, exist_ok=True)
    i, n = map(int, a.shard.split('/'))
    todo = [(p, f) for p, f in listing(a.start, a.rps) if zlib.crc32(p.encode()) % n == i]
    have = {os.path.basename(p)[:-8] for p in glob.glob(os.path.join(CACHE, '*.parquet'))}
    todo = [(p, f) for p, f in todo if os.path.basename(p)[:-4] not in have]
    print(f'FETCH shard={a.shard} todo={len(todo)}', flush=True)
    done = err = blocked = 0
    for p, f in todo:
        if blocked >= 3:
            print('ABORT: SEC is blocking this IP; rerun later', flush=True); err += 1; break
        try:
            acc, d, _ = parse(get('https://www.sec.gov/Archives/' + p, a.rps).text)
            o = os.path.join(CACHE, acc + '.parquet')
            d.to_parquet(o + '.tmp', index=False); os.replace(o + '.tmp', o); done += 1; blocked = 0
        except Blocked as e:
            blocked += 1; err += 1; print('BLOCKED', p, flush=True)
        except Exception as e:  # one bad filing never stops the run; it is retried next run
            err += 1; print('ERR', p, type(e).__name__, str(e)[:200], flush=True)
        if done and done % 500 == 0:
            print(f'progress shard={a.shard} done={done} err={err}', flush=True)
    print(f'SEC_13F_FETCH shard={a.shard} fetched={done} errors={err}', flush=True)
    return err


MON = {m: i + 1 for i, m in enumerate('jan feb mar apr may jun jul aug sep oct nov dec'.split())}


def bulk_end(n):
    """Last filing date a bulk file covers, from its SEC zip name; '' for daily files and unknown names."""
    m = re.match(r'\d{2}[a-z]{3}\d{4}-(\d{2})([a-z]{3})(\d{4})_form13f', n)
    if m:
        return f'{m[3]}-{MON[m[2]]:02d}-{m[1]}'
    m = re.match(r'(\d{4})q(\d)_form13f', n)
    return (dt.date(int(m[1]) + (m[2] == '4'), 1 if m[2] == '4' else int(m[2]) * 3 + 1, 1) - dt.timedelta(1)).isoformat() if m else ''


def assemble(a):
    """Stream every cached filing into its acceptance month's file, in acceptance order: peak memory is one filing,
    not the whole set (the all-in-memory version peaked at 3.7 GB, over the loop pod's 3Gi)."""
    import pyarrow as pa, pyarrow.parquet as pq
    bulk = set()
    for b in sorted(glob.glob(os.path.join(OUT, '*_form13f.parquet'))):
        if bulk_end(os.path.basename(b)) >= a.start:
            bulk |= set(pq.read_table(b, columns=['accession']).column(0).to_pylist())
    schema = pa.schema([('accession', pa.string()), ('manager_cik', pa.int64()), ('manager_name', pa.string()),
                        ('submission_type', pa.string()), ('filed', pa.timestamp('ns')), ('period_of_report', pa.timestamp('ns')),
                        ('issuer', pa.string()), ('title_class', pa.string()), ('cusip', pa.string()), ('value_usd', pa.int64()),
                        ('shares', pa.int64()), ('share_type', pa.string()), ('put_call', pa.string()), ('discretion', pa.string()),
                        ('available_at', pa.timestamp('ns', tz='UTC'))])
    order = []
    for p in glob.glob(os.path.join(CACHE, '*.parquet')):
        t = pq.read_table(p, columns=['accession', 'filed', 'available_at'])
        if t.num_rows:
            order.append((t.column('available_at')[0].value, t.column('accession')[0].as_py(), t.column('filed')[0].as_py(), p))
    order.sort()
    start = pd.Timestamp(a.start)
    writers, counts, dropped = {}, {}, 0
    try:
        for _, acc, filed, p in order:
            if pd.Timestamp(filed) < start:
                continue
            if acc in bulk:
                dropped += 1; continue
            m = pd.Timestamp(filed).strftime('%Y-%m')
            if m not in writers:
                writers[m] = pq.ParquetWriter(os.path.join(OUT, f'daily_{m}_form13f.parquet.part'), schema)
            writers[m].write_table(pq.read_table(p).select(COLS).cast(schema))
            n = counts.setdefault(m, [0, 0]); n[0] += pq.read_metadata(p).num_rows; n[1] += 1
    finally:
        for w in writers.values():
            w.close()
    for m in writers:
        o = os.path.join(OUT, f'daily_{m}_form13f.parquet')
        os.replace(o + '.part', o)
        print(f'daily_{m}', counts[m][0], counts[m][1], 'filings', flush=True)
    print(f'SEC_13F_ASSEMBLE rows={sum(c[0] for c in counts.values())} filings={sum(c[1] for c in counts.values())} '
          f'cached_nonempty={len(order)} in_bulk_dropped={dropped}')


def main():
    p = argparse.ArgumentParser()
    p.add_argument('step', nargs='?', default='all', choices=('fetch', 'assemble', 'all'))
    p.add_argument('--start', default='2026-09-01')
    p.add_argument('--shard', default='0/1')
    p.add_argument('--rps', type=float, default=4)
    a = p.parse_args()
    err = fetch(a) if a.step in ('fetch', 'all') else 0
    if a.step in ('assemble', 'all'):
        assemble(a)
    sys.exit(1 if err else 0)


if __name__ == '__main__':
    main()
