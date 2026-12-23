"""One split per real event in the live door's /v3/reference/splits answer (quantum-navigator's rule 86a52ec8/e73e7ca3 via quantum-data
953d973b, 12-23; plan:P20). The vendor lists some splits twice (187 ticker-days on 12-23) and a reader that multiplies every row adjusts
twice. Per ticker + execution_date, over the rows the vendor returns now:
  a ratio below 1 AND one above 1      two events (a reverse and a forward split the same day): every row kept
  the same ratio more than once        one row
  one direction, different ratios      the first-seen row the vendor still returns
First seen = earliest captured_at of the row's RATIO for that key in splits_vintages_v1 (our captures, from 2026-11-14), not of its id: the vendor
issues new ids for the same split (TSM 2007-06-08 has four ids for two ratios, and the id rule picked the later one on a paged answer). Most pairs
were both in the first capture: a tie goes to the ratio split_factors_pit_v1 recorded first, then to the lowest id.
A row chosen by such a tie between different ratios carries split_choice: recorded_first (split_factors_pit_v1) or lowest_id.
A pair can be cut by a page boundary: on a paged answer (cursor sent or next_url returned) the other rows of the key come from
splits.parquet (re-pulled three times a day). An unpaged answer is judged on its own rows only.
Files are read by a background thread, so slow storage never holds a request; with no files loaded ties fall to the lowest id."""
import json, os, sys, threading, time

REF = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
VINT = os.environ.get('QF_SPLITS_VINTAGES', REF + 'splits_vintages_v1.parquet')
CUR = os.environ.get('QF_SPLITS_CURRENT', REF + 'splits.parquet')
PIT = os.environ.get('QF_SPLITS_PIT', '/mnt/nas/data/quantum/refdata/split_factors_pit_v1.parquet')
PATH = '/v3/reference/splits'
EPS = 1e-6
_ST = {'sig': None, 'seen': {}, 'first': {}, 'cur': {}, 'loaded': False}
_READY = threading.Event()


def ratio(r):
    return float(r['split_to']) / float(r['split_from'])


def _key(r):
    return r['ticker'], str(r['execution_date'])[:10]


def load():
    import pyarrow.parquet as pq
    sig = tuple(os.stat(p).st_mtime_ns for p in (VINT, CUR, PIT))
    if sig == _ST['sig']:
        return
    seen, first, cur = {}, {}, {}
    for r in pq.read_table(VINT, columns=['ticker', 'execution_date', 'split_from', 'split_to', 'captured_at']).to_pylist():
        if r['split_from'] and r['split_to']:
            seen.setdefault(_key(r), []).append((ratio(r), r['captured_at'].timestamp()))
    for r in pq.read_table(CUR, columns=['id', 'ticker', 'execution_date', 'split_from', 'split_to']).to_pylist():
        cur.setdefault(_key(r), []).append(r)
    cur = {k: v for k, v in cur.items() if len(v) > 1}
    for r in pq.read_table(PIT, columns=['ticker', 'ex_date', 'split_from', 'split_to', 'price_divisor', 'available_utc', 'version']).to_pylist():
        if not r['price_divisor'] or not r['split_from']:
            continue
        k, o = (r['ticker'], str(r['ex_date'])[:10]), (r['available_utc'], r['version'])
        if k in cur and (k not in first or o < first[k][0]):
            first[k] = (o, ratio(r))
    _ST.update(sig=sig, seen=seen, first={k: v[1] for k, v in first.items()}, cur=cur, loaded=True)


def _loop():
    while True:
        try:
            load()
        except Exception as e:   # keep the last good tables
            print(f'split_dups: load failed: {type(e).__name__}: {str(e)[-100:]}', file=sys.stderr, flush=True)
        _READY.set(); time.sleep(300)


def start():
    threading.Thread(target=_loop, daemon=True, name='split_dups').start()


def dropped(rows, paged, st=None):
    """(ids in rows that repeat an event, {id of a kept row: how a first-seen tie between different ratios was settled})."""
    st = st or _ST; g, out, tie = {}, set(), {}
    for r in rows:
        g.setdefault(_key(r), {})[r['id']] = r
    for k, here in g.items():
        al = {**({r['id']: r for r in st['cur'].get(k, ())} if paged else {}), **here}
        if len(al) < 2:
            continue
        rs = {i: ratio(r) for i, r in al.items()}
        if min(rs.values()) < 1 < max(rs.values()):
            continue
        f = st['first'].get(k)
        seen = lambda i: min((t for q, t in st['seen'].get(k, ()) if abs(rs[i] / q - 1) < EPS), default=float('inf')); hit = lambda i: bool(f) and abs(rs[i] / f - 1) < EPS
        keep = min(al, key=lambda i: (seen(i), not hit(i), i))
        if keep in here and any(seen(i) == seen(keep) and abs(rs[i] / rs[keep] - 1) >= EPS for i in al):
            tie[keep] = 'recorded_first' if hit(keep) else 'lowest_id'
        out |= {i for i in here if i != keep}
    return out, tie


def apply(body, q):
    """(body without the repeated rows, rows removed). q = the request's (name, value) pairs."""
    _READY.wait(5)
    b = json.loads(body); rows = b.get('results') or []
    d, tie = dropped(rows, bool(b.get('next_url')) or any(k == 'cursor' for k, _ in q))
    if not d and not tie:
        return body, 0
    b['results'] = [{**r, 'split_choice': tie[r['id']]} if r['id'] in tie else r for r in rows if r['id'] not in d]
    for c in ('count', 'resultsCount'):
        if c in b:
            b[c] = len(b['results'])
    return json.dumps(b, separators=(',', ':')).encode(), len(d)
