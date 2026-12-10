"""Splits, dividends and financials on the REST replay door, strict as of the run's clock (quantum-navigator ASSIGN 12-09,
Ben accepted ask quantum-navigator/aa4 17:05Z). The rows and rules are the registry's own (data/registry/visible.py), applied
here with pyarrow only:

  /v3/reference/splits       split_factors_pit_v1 (QF_SPLITS_PIT): a row is visible at floor_min(available_utc) + 60 s and
                             stops being in force at floor_min(superseded_utc) + 60 s; latest visible row per (ticker, ex_date).
                             Same rows and rule as adjusted=true on the aggs paths (stock_aggs._splits).
  /v3/reference/dividends    dividends_pit_v1 (QF_DIVIDENDS_PIT, rest_pit/dividends.parquet): asof_cadence daily on
                             knowable_at_utc, so a row is visible from 00:00 ET of the day after its knowable_at ET date;
                             latest visible row per key (a later amount correction stays hidden until it is visible).
  /vX/reference/financials   fundamentals_pit_v1 (QF_FUNDAMENTALS_PIT): visible at floor_min(available_at_utc) + 60 s
                             (EDGAR dissemination of the accepting filing, or landing, whichever is later); latest visible row
                             per (ticker, period_end, form), so a restatement or amendment filed after the clock is hidden.

Query (as the vendor where it applies): ticker (financials: REQUIRED), order asc|desc, limit (default 10, max 1000), cursor
(next_url). Splits: execution_date[.gte|.gt|.lte|.lt]. Dividends: ex_dividend_date[...], cash_amount[...]. Financials:
period_of_report_date[...], filing_date[...] (ET date the row became visible), timeframe quarterly|annual (10-Q|10-K forms).
Financials shape is NOT the vendor's: each result carries the as-filed values flat under "fields" (the dataset's columns), plus
the vendor's top keys where they map (tickers, cik, end_date, filing_date, acceptance_datetime, timeframe, source_filing_accn).
X-QF-Shape says so on every answer. Refusals are named: ticker_required, bad_query, not_in_lane.

Added 12-09 (quantum-navigator ASSIGN 18:50Z), both read from the registry's own version stores (QF_ASOF_STORE/<name>/
versions.parquet), whose visible_at column is visible.py's rule already applied by the store build:
  /stocks/v1/short-interest  short_interest_pit_v1: latest version per key (ticker|settlement_date) with visible_at <= clock.
                             visible_at = knowable_at_utc minute + 60 s; knowable_at = FINRA publication, modelled as the next
                             XNYS open after settlement_date + 8 XNYS sessions (98%), or FINRA's own available_at where later.
                             ticker REQUIRED. settlement_date[...]. days_to_cover 999.99 (vendor cap) served as null + capped flag.
  /qf/v1/congress-trades     congress_trades_v2.parquet trade rows, each from its filing's congress_ptr_public_v1 available_at
                             and first_seen_at (when the PTR became public: modelled House listing 09:15 / Senate next weekday
                             09:30, or measured first-seen), the later + 60 s, then minute + 60 s; filingStatus never served
                             (learned later); id = content hash. History from 2013.
  /qf/v1/listing-notices     exchange_listing_notices_v2 (8-K deficiency, 25-NSE, 25, 8-A12B; visible at the next XNYS session
                             after filedDate at 16:00 ET: our daily regen lands it the next session 07:46-15:47 ET) merged per accession with sec_filing_events_v2 8-K Item 3.01 rows (minute, EDGAR
                             acceptance): the 8-K row shows from acceptance, the richer exchange row from its release.
                             ticker optional; filedDate[...], eventType. visible_at = first capture minute + 60 s, so a disclosure shows from
                             when we captured it, never from its modelled filing time. Not a vendor path (X-QF-Shape).
                             ticker optional; filedDate[...], transactionDate[...].

Added 12-10 (quantum-navigator ASSIGN 30063d41, plan:P20; type codes and universe of event books AJ2-P, AJ2-40, AU-S, AV-B):
  /qf/v1/security-types      security_type_monthend_pit_v1 (QF_SECURITY_TYPES): the vendor's security type (CS, ETF, ADRC, ...)
                             of every ticker at each month-end snapshot; a row is visible at floor_min(available_at) + 60 s
                             (registry: asof_cadence minute, latest_per ticker). Served: the latest visible row per ticker.
                             With ticker: that ticker over every snapshot. Without: the universe, from the two newest snapshots
                             with any visible row (a ticker absent from both is absent from the vendor's listing and not
                             served). type (comma list) and active (true|false) filter. Not a vendor path (X-QF-Shape)."""
import datetime as dt, json, os, re, threading, urllib.parse
from zoneinfo import ZoneInfo

ET = ZoneInfo('America/New_York')
M = 60 * 10 ** 9
SPLITS = os.environ.get('QF_SPLITS_PIT', '/mnt/nas/data/quantum/refdata/split_factors_pit_v1.parquet')
DIVS = os.environ.get('QF_DIVIDENDS_PIT', '/mnt/nas/data/quantum/refdata/rest_pit/dividends.parquet')
FUND = os.environ.get('QF_FUNDAMENTALS_PIT', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/fundamentals_pit_v1.parquet')
STORE = os.environ.get('QF_ASOF_STORE', '/mnt/db/quantum/qf-data/asof')
PATHS = {'/qf/v1/listing-notices': 'listing_notices', '/stocks/v1/short-interest': 'short_interest', '/qf/v1/congress-trades': 'congress', '/v3/reference/splits': 'splits', '/v3/reference/dividends': 'dividends', '/vX/reference/financials': 'financials', '/qf/v1/security-types': 'security_types'}
LANES = {'splits': 'split_factors_pit_v1 (registry rule: available_utc minute + 60 s, superseded_utc honoured)',
         'dividends': 'dividends_pit_v1 (registry rule: knowable_at_utc daily, latest per key)',
         'financials': 'fundamentals_pit_v1 (registry rule: available_at_utc minute + 60 s, latest per ticker/period_end/form)',
         'short_interest': 'short_interest_pit_v1 (registry store visible_at: knowable_at_utc minute + 60 s, latest per key)',
         'congress': 'congress_trades_v2 rows at congress_ptr_public_v1 available_at (filing public time) minute + 60 s',
         'listing_notices': 'exchange_listing_notices_v2 (daily on filedDate) + sec_filing_events_v2 8-K Item 3.01 (store visible_at)',
         'security_types': 'security_type_monthend_pit_v1 (registry rule: available_at minute + 60 s, latest per ticker)'}
_LOCK = threading.Lock()   # one read at a time: ~360-410 MiB peak each over a 272 MiB baseline in a 1 GiB container (12-09)
# Each read runs in a fresh child process (one task per child) so its arrow buffers are returned to the OS when it exits.
# In-process, the allocator kept freed memory and a dividends read on top of earlier reads was OOM-killed at 1.04 GB anon
# (server4 kernel 2026-12-09 13:55:47 ET, quantum-navigator repro APPXX). QF_REF_INPROC=1 reads in-process (tests).
FIN_KEYS = ('ticker', 'tradeable_from', 'available_at_utc', 'accepted_at_utc', 'landed_at', 'ticker_type', 'ticker_src')


def match(path):
    return path in PATHS


def _hdr(kind):
    h = {'X-QF-Lane': LANES[kind]}
    if kind == 'financials':
        h['X-QF-Shape'] = 'as-filed rows flat under results[].fields; not the vendor financials nesting'
    if kind == 'congress':
        h['X-QF-Shape'] = 'congress_trades_v2 rows (House Clerk PTRs + Senate eFD) plus available_at and id; no vendor equivalent'
    if kind == 'security_types':
        h['X-QF-Shape'] = 'security_type_monthend_pit_v1 rows (snap, ticker, type, cik, active, available_basis) plus visible_at; no vendor equivalent'
    if kind == 'listing_notices':
        h['X-QF-Shape'] = 'exchange_listing_notices_v2 rows or 8-K Item 3.01 rows, plus source and visible_at; no vendor equivalent'
    return h


def _ref(kind, status, code, msg, **kw):
    return status, {'status': 'ERROR', 'refused': code, 'message': msg, **kw}, _hdr(kind)


def _ns(v):
    """int ns UTC for a pyarrow scalar value (int ns/us, datetime) or None."""
    if v is None: return None
    if isinstance(v, int): return v
    return int(v.timestamp() * 10 ** 9) if hasattr(v, 'timestamp') else None


def _minute_vis(ns, clock):
    return ns is not None and (ns // M) * M + M <= clock


def _daily_vis(ns, clock):
    if ns is None: return False
    d = dt.datetime.fromtimestamp(ns / 1e9, ET).date() + dt.timedelta(days=1)
    return int(dt.datetime.combine(d, dt.time(), ET).timestamp()) * 10 ** 9 <= clock


def _et_date(ns):
    return dt.datetime.fromtimestamp(ns / 1e9, ET).date().isoformat()


def _filt(rows, q, fields):
    ops = (('', lambda a, b: a == b), ('.gte', lambda a, b: a >= b), ('.gt', lambda a, b: a > b),
           ('.lte', lambda a, b: a <= b), ('.lt', lambda a, b: a < b))
    for fld, conv in fields:
        for op, f in ops:
            if fld + op in q:
                v = conv(q[fld + op])
                rows = [o for o in rows if o.get(fld) is not None and f(conv(o[fld]), v)]
    return rows


_CHILD = ('import pickle, sys; sys.path.insert(0, sys.argv[1]); import ref_pit; fn, a = pickle.load(sys.stdin.buffer); '
          'pickle.dump(getattr(ref_pit, fn)(*a), sys.stdout.buffer, protocol=5)')


def _read(path, cols, tk, tcol='ticker', contains=None):
    return _call('_read1', path, cols, tk, tcol, contains)


def _call(fn, *a):
    """globals()[fn](*a), in a fresh child process unless QF_REF_INPROC=1 (see _LOCK)."""
    if os.environ.get('QF_REF_INPROC') == '1':
        return globals()[fn](*a)
    import pickle, subprocess, sys
    with _LOCK:
        p = subprocess.run([sys.executable, '-c', _CHILD, os.path.dirname(os.path.abspath(__file__))],
                           input=pickle.dumps((fn, a)), capture_output=True, timeout=120)
    if p.returncode:
        raise RuntimeError(f'ref_pit read child exit {p.returncode}: {p.stderr.decode(errors="replace")[-300:]}')
    return pickle.loads(p.stdout)


def _read1(path, cols, tk, tcol='ticker', contains=None):
    """Rows of `path` for ticker tk (all rows when tk is None), streamed in 64k-row batches and filtered per batch: a pyarrow
    filter or a row-group read decodes whole column chunks (620-700 MiB peak on the fundamentals and dividends files,
    measured 12-09) and the door container is capped at 1 GiB. Row groups whose ticker min/max exclude tk are skipped."""
    import pyarrow as pa, pyarrow.parquet as pq, pyarrow.compute as pc
    pf = pq.ParquetFile(path)
    cols = list(cols or pf.schema_arrow.names)
    ti = pf.schema_arrow.get_field_index(tcol) if tcol else -1
    groups = []
    for g in range(pf.metadata.num_row_groups):
        st = pf.metadata.row_group(g).column(ti).statistics if tk and ti >= 0 else None
        if st is not None and st.has_min_max and not (st.min <= tk <= st.max):
            continue
        groups.append(g)
    if not groups:
        return []
    parts = []
    extra = [c for c in ((tcol,) if tk and ti >= 0 else ()) + ((contains[0],) if contains else ()) if c not in cols]
    for b in pf.iter_batches(batch_size=65536, row_groups=groups, columns=cols + extra):
        if tk and ti >= 0:
            b = b.filter(pc.equal(b.column(tcol), tk))
        if contains and b.num_rows:
            b = b.filter(pc.fill_null(pc.match_substring(b.column(contains[0]), contains[1]), False))
        if b.num_rows:
            parts.append(pa.Table.from_batches([b]).select(cols))
    return pa.concat_tables(parts).to_pylist() if parts else []


def splits(clock, tk):
    best = {}
    for o in _read(SPLITS, ['ticker', 'ex_date', 'split_from', 'split_to', 'price_divisor', 'available_utc', 'superseded_utc', 'version'], tk):
        a, s = o['available_utc'], o['superseded_utc']
        if not o['price_divisor'] or not _minute_vis(a, clock) or (s is not None and _minute_vis(s, clock)):
            continue
        k = (o['ticker'], str(o['ex_date'])[:10])
        if k not in best or a >= best[k][0]:
            best[k] = (a, o)
    return [{'execution_date': k[1], 'split_from': o['split_from'], 'split_to': o['split_to'], 'ticker': k[0],
             'id': f"{k[0]}-{k[1]}-v{o['version']}"} for k, (a, o) in best.items()]


def dividends(clock, tk):
    best = {}
    for o in _read(DIVS, ['key', 'knowable_at_utc', 'first_seen_utc', 'row_json', 'ticker'], tk):
        a = _ns(o['knowable_at_utc'])
        if not _daily_vis(a, clock):
            continue
        r = (a, _ns(o['first_seen_utc']) or 0)
        if o['key'] not in best or r >= best[o['key']][0]:
            best[o['key']] = (r, o)
    return [json.loads(o['row_json']) for _, o in best.values()]


def financials(clock, tk):
    best = {}
    for o in _read(FUND, None, tk):
        a = _ns(o['available_at_utc'])
        if not _minute_vis(a, clock):
            continue
        k = (o['period_end'], o['form'])
        if k not in best or a >= best[k][0]:
            best[k] = (a, o)
    out = []
    for (pe, form), (a, o) in best.items():
        f = {c: (v.isoformat() if hasattr(v, 'isoformat') else v) for c, v in o.items() if c not in FIN_KEYS and v is not None}
        out.append({'tickers': [tk], 'cik': o.get('cik'), 'end_date': str(pe)[:10], 'filing_date': _et_date(a),
                    'acceptance_datetime': o['accepted_at_utc'].isoformat() if o.get('accepted_at_utc') else None,
                    'available_at_utc': o['available_at_utc'].isoformat(), 'form': form,
                    'timeframe': {'10-K': 'annual', '10-K/A': 'annual', '10-Q': 'quarterly', '10-Q/A': 'quarterly'}.get(form, form),
                    'source_filing_accn': o.get('accn'), 'fields': f})
    return out


def _store(name):
    return os.path.join(STORE, name, 'versions.parquet')


def short_interest(clock, tk):
    best = {}
    for o in _read(_store('short_interest_pit_v1'), ['key', 'ticker', 'visible_at', 'seq', 'row_json', 'days_to_cover_capped'], tk):
        if o['visible_at'] is None or o['visible_at'] > clock:
            continue
        r = (o['visible_at'], o['seq'])
        if o['key'] not in best or r >= best[o['key']][0]:
            best[o['key']] = (r, o)
    out = []
    for _, o in best.values():
        d = json.loads(o['row_json'])
        if o['days_to_cover_capped']:
            d['days_to_cover'] = None
        d['days_to_cover_capped'] = bool(o['days_to_cover_capped'])
        out.append(d)
    return out


CONG_DROP = ('event_time', 'seq', 'version', 'h', 'captured_at', 'backfill', 'filingStatus')


CONG = os.environ.get('QF_CONGRESS_TRADES', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/congress_trades_v2.parquet')
PTR = os.environ.get('QF_CONGRESS_PTR', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/congress_ptr_public_v1.parquet')


def congress(clock, tk):
    """congress_trades_v2.parquet trade rows, each visible from its filing's congress_ptr_public_v1 available_at minute + 60 s
    (a PTR is public as one document; an amendment is a new filing). id = sha1 of the row's content."""
    import hashlib
    # max(available_at, first_seen_at) + 60 s, then the minute rule: the House 09:15 model shows at 09:17:00 ET, and a filing we
    # first saw later shows from its first sight (quantum-reviewer ad622a1: House 11-11 / 12-01 first seen 09:16:13 / 09:16:19 ET)
    avail = {o['filingId']: max(_ns(o['available_at']) or 0, _ns(o['first_seen_at']) or 0) + M
             for o in _read(PTR, ['filingId', 'available_at', 'first_seen_at'], None, None) if o['available_at'] is not None}
    out = []
    for o in _read(CONG, None, tk):
        a = avail.get(o['filingId'])
        if not _minute_vis(a, clock):
            continue
        # filingStatus (Deleted / Amended) is learned after the filing was public: never served (quantum-reviewer ad622a1)
        d = {c: (v.isoformat() if hasattr(v, 'isoformat') else v) for c, v in o.items() if c != 'filingStatus'}
        for c in ('filedDate', 'transactionDate', 'notificationDate'):
            if d.get(c): d[c] = d[c][:10]
        d['id'] = hashlib.sha1(json.dumps(d, sort_keys=True, default=str).encode()).hexdigest()[:16]
        d['visible_at'] = dt.datetime.fromtimestamp(((a // M) * M + M) / 1e9, dt.timezone.utc).isoformat()
        out.append(d)
    return out


ELN = os.environ.get('QF_LISTING_NOTICES', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/exchange_listing_notices_v2.parquet')
XNYS_CLOSURES = os.environ.get('QF_XNYS_CLOSURES') or next(p for p in ('/registry/xnys_closures.txt', '/mnt/nas/data/code/forks/mcp_polygon/data/registry/xnys_closures.txt') if os.path.exists(p))
_CL = {}


def _next_session(d):
    """The first XNYS session strictly after date d (visible.py _sessions_after, bdays 1: a weekend d counts from the session
    before it, so Sat/Sun -> Mon). Closures from the registry's xnys_closures.txt."""
    if 'd' not in _CL:
        _CL['d'] = {l.strip() for l in open(XNYS_CLOSURES) if l.strip() and not l.startswith('#')}
    x = d + dt.timedelta(days=1)
    while x.weekday() >= 5 or x.isoformat() in _CL['d']:
        x += dt.timedelta(days=1)
    return x


ELN_AT = dt.time(16, 0)   # release: next XNYS session after filedDate at 16:00 ET (max measured first capture 15:47 ET, 11-16)
SFE_COLS = ['accession', 'visible_at', 'form', 'items', 'filedDate', 'acceptanceDateTime', 'company', 'cik', 'url', 'ticker_asof']


def _iso(v):
    return v.isoformat() if hasattr(v, 'isoformat') else v


def listing_notices(clock, tk):
    """exchange_listing_notices_v2 (next XNYS session after filedDate at 16:00 ET) merged with sec_filing_events_v2 8-K Item 3.01 rows
    (store visible_at, minute). Per accession: the exchange row once visible, else the 8-K store row once visible."""
    sfe = {}
    for o in _read(_store('sec_filing_events_v2'), SFE_COLS, tk, 'ticker_asof', ('items', '3.01')):
        if o['visible_at'] is None or o['visible_at'] > clock:
            continue
        if o['accession'] not in sfe or o['visible_at'] < sfe[o['accession']]['visible_at']:
            sfe[o['accession']] = o
    out, seen = [], set()
    for o in _read(ELN, None, None, None):
        if tk and tk not in [x.strip() for x in (o.get('tickers') or '').split(',')]:
            continue
        fd = o.get('filedDate')
        if not fd:
            continue
        vis = int(dt.datetime.combine(_next_session(dt.date.fromisoformat(fd[:10])), ELN_AT, ET).timestamp()) * 10 ** 9
        if vis > clock:
            continue
        acc = o.get('accessionNumber')
        d = {c: _iso(v) for c, v in o.items()}
        d.update(source='exchange_listing_notices_v2', visible_at=dt.datetime.fromtimestamp(vis / 1e9, dt.timezone.utc).isoformat())
        if acc in sfe:
            d['acceptanceDateTime'] = _iso(sfe[acc]['acceptanceDateTime'])
        if acc:
            seen.add(acc)
        out.append(d)
    for acc, o in sfe.items():
        if acc in seen:
            continue
        out.append({'eventType': 'deficiency', 'form': o['form'], 'filedDate': str(o['filedDate'])[:10], 'company': o['company'],
                    'cik': o['cik'], 'tickers': o['ticker_asof'], 'accessionNumber': acc, 'items': o['items'],
                    'acceptanceDateTime': _iso(o['acceptanceDateTime']), 'documentUrl': o['url'], 'source': 'sec_filing_events_v2',
                    'visible_at': dt.datetime.fromtimestamp(o['visible_at'] / 1e9, dt.timezone.utc).isoformat()})
    return out


SECT = os.environ.get('QF_SECURITY_TYPES', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/security_type_monthend_pit_v1.parquet')
SECT_COLS = ['snap', 'ticker', 'type', 'cik', 'active', 'available_at', 'available_basis']


def _sectype1(path, clock, tk):
    """Latest visible row per ticker of security_type_monthend_pit_v1 at clock (floor_min(available_at) + 60 s <= clock).
    tk: every snapshot of that ticker. None: the two newest snapshots with a visible row (~75k rows, not the 5.9M file)."""
    import pyarrow as pa, pyarrow.parquet as pq, pyarrow.compute as pc
    pf = pq.ParquetFile(path)
    vis = lambda b: pc.less(b.column('available_at'), pa.scalar((clock // M) * M, pa.timestamp('ns', 'UTC')))
    si = pf.schema_arrow.get_field_index('snap')
    groups, keep = list(range(pf.metadata.num_row_groups)), None
    if tk is None:
        snaps = set()
        for b in pf.iter_batches(batch_size=1 << 20, columns=['snap', 'available_at']):
            snaps.update(pc.unique(b.column('snap').filter(vis(b))).to_pylist())
        if not snaps:
            return []
        keep = sorted(snaps)[-2:]
        groups = [g for g in groups if not ((st := pf.metadata.row_group(g).column(si).statistics) is not None and st.has_min_max
                                            and (st.max < keep[0] or st.min > keep[-1]))]
    best = {}
    for b in pf.iter_batches(batch_size=65536, row_groups=groups, columns=SECT_COLS):
        m = vis(b)
        if tk is not None:
            m = pc.and_(m, pc.equal(b.column('ticker'), tk))
        else:
            m = pc.and_(m, pc.is_in(b.column('snap'), value_set=pa.array(keep, pa.date32())))
        for o in b.filter(m).to_pylist():
            r = (o['snap'], o['available_at'])
            if o['ticker'] not in best or r > best[o['ticker']][0]:
                best[o['ticker']] = (r, o)
    out = []
    for _, o in best.values():
        a = _ns(o['available_at'])
        o['visible_at'] = dt.datetime.fromtimestamp(((a // M) * M + M) / 1e9, dt.timezone.utc).isoformat()
        o['snap'], o['available_at'] = o['snap'].isoformat(), _iso(o['available_at'])
        out.append(o)
    return out


def security_types(clock, tk):
    return _call('_sectype1', SECT, clock, tk)


def serve(r, query):
    kind = PATHS.get(r.path)
    if not kind:
        return 404, {'status': 'ERROR', 'refused': 'not_in_lane', 'message': f'{r.path}: not a reference path'}, {}
    q = {k: v[-1] for k, v in urllib.parse.parse_qs(query or '', keep_blank_values=True).items()}
    tk = q.get('ticker')
    try:
        order = q.get('order', 'asc'); limit = int(q.get('limit', 10)); cur = int(q.get('cursor', 0))
        if order not in ('asc', 'desc') or not 1 <= limit <= 1000 or cur < 0:
            raise ValueError('order asc|desc, limit 1..1000, cursor >= 0')
        if kind == 'financials':
            if not tk:
                return _ref(kind, 400, 'ticker_required', 'financials are served per ticker: give ticker=<T>')
            rows = financials(r.clock_ns, tk)
            if q.get('timeframe'):
                rows = [o for o in rows if o['timeframe'] == q['timeframe']]
            rows = _filt([dict(o, period_of_report_date=o['end_date']) for o in rows], q, (('period_of_report_date', str), ('filing_date', str)))
            for o in rows: o.pop('period_of_report_date')
            key = lambda o: (o['end_date'], o['filing_date'])
        elif kind == 'short_interest':
            if not tk:
                return _ref(kind, 400, 'ticker_required', 'short interest is served per ticker: give ticker=<T>')
            rows = _filt(short_interest(r.clock_ns, tk), q, (('settlement_date', str),))
            key = lambda o: (o['settlement_date'], o['ticker'])
        elif kind == 'congress':
            rows = _filt(congress(r.clock_ns, tk), q, (('filedDate', str), ('transactionDate', str)))
            key = lambda o: (o.get('filedDate') or '', o.get('available_at') or '', o.get('member') or '', o.get('id') or '')
        elif kind == 'listing_notices':
            rows = _filt(listing_notices(r.clock_ns, tk), q, (('filedDate', str),))
            if q.get('eventType'):
                rows = [o for o in rows if o.get('eventType') == q['eventType']]
            key = lambda o: (o.get('filedDate') or '', o.get('accessionNumber') or '', o.get('eventType') or '')
        elif kind == 'security_types':
            rows = security_types(r.clock_ns, tk)
            if q.get('type'):
                ty = set(q['type'].split(','))
                rows = [o for o in rows if o.get('type') in ty]
            if q.get('active') in ('true', 'false'):
                rows = [o for o in rows if o.get('active') is (q['active'] == 'true')]
            key = lambda o: o['ticker']
        elif kind == 'splits':
            rows = _filt(splits(r.clock_ns, tk), q, (('execution_date', str),))
            key = lambda o: (o['execution_date'], o['ticker'])
        else:
            rows = _filt(dividends(r.clock_ns, tk), q, (('ex_dividend_date', str), ('cash_amount', float)))
            key = lambda o: (o.get('ex_dividend_date') or '', o.get('ticker') or '')
    except ValueError as e:
        return _ref(kind, 400, 'bad_query', str(e))
    rows.sort(key=key, reverse=order == 'desc')
    body = {'status': 'OK', 'request_id': f'replay-{r.run}', 'results': rows[cur:cur + limit]}
    if cur + limit < len(rows):
        nq = dict(q); nq['cursor'] = cur + limit
        body['next_url'] = f'/_replay/v0{r.path}?' + urllib.parse.urlencode(nq)
    return 200, body, _hdr(kind)
