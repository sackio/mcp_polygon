"""Shared loader for registry datasets (massive seat, 2026-10-30; tradedesk centralization sweep 10-29).

    import sys; sys.path.insert(0, '/mnt/nas/data/code/forks/mcp_polygon/data/registry')
    from load import load, minute_bars, path
    df = load('sec_form4_acceptance_v1', cols=['accession', 'acceptance_datetime'],
              filters=[('filing_date', '>=', '2020-01-01')], asof='2024-06-30 16:00')
    bars = minute_bars('2026-10-29', ['AAPL', 'MSFT'], cols=['ticker', 'window_start', 'close'])

load(): path from catalog.json (meta + external, rebuilt by build_catalog.py); when the entry is node_cache and the
node-local copy exists (<CACHE_ROOT>/<absolute NAS path>) that copy is read instead.
asof applies visible.py (max(first_available, cadence-period close)); a dataset without a rule raises visible.NoRule rather than silently skipping
filters are pyarrow-style tuples. minute_bars(): one day of the ts-sorted minute_aggs_v1 corpus, ticker 'in'
filter + column projection; window_start is epoch NANOSECONDS UTC, rows sorted by window_start, not by ticker.

REGISTRY_REMOTE=<url> (replay book containers, thread-alpaca-1 11-21): every call goes to that URL and no file is opened;
the server (the harness gate container) applies the as-of clip. Code files a book container needs: load.py, visible.py.
  POST <url>/load        {"name", "cols": [..]|null, "filters": [[col, op, val], ..]|null, "asof": str|null} -> Arrow IPC stream
  POST <url>/minute_bars {"day", "tickers": [..]|null, "cols": [..]|null}                                  -> Arrow IPC stream
  GET  <url>/entry/<name> -> the catalog entry (JSON object; 404 = not in catalog -> KeyError)
  GET  <url>/catalog      -> {"datasets": [entry, ..]}
A non-2xx answer raises RemoteError with the server's body; the server's refusal (no rule, before pit_from) arrives that way.

REGISTRY_REPLAY_BOOK=<book id> (the replay gate server ONLY, never a live book; quantum-navigator ruling 11-21): every as-of
read is clamped to registry file v0 ($QF_REGISTRY_V0, default registry_v0.json here): rows whose event time is before the
dataset's pit_from are dropped, unless a reviewer licence covers (dataset, book, key value); a dataset not in the file, or
with pit_from null and no licence, raises visible.NoRule. Licences: $REGISTRY_LICENCES = <quantum-reviewer repo>@<commit>
(read with git show, so a dirty worktree is never read) or a plain directory of <dataset>.json. Every clamp appends to
READS {dataset, pit_from, licence, licence_commit, licence_sha256, licence_from, licensed, licence_refused, rows_dropped}:
the run's reads, for the certificate. A licence counts only if it passes the qfdata licence schema ($QF_PIPELINE), its
entry_sha256 equals entry_sha256(current entry) and scope.book is this book; it covers scope.tickers from scope.from on.
scope.book_commit, when set, must match $REGISTRY_REPLAY_BOOK_COMMIT (unset = refused).
Anything else (missing commit, unreadable, invalid, changed entry, other book commit) clamps."""
import json, os
import pandas as pd

REG = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.dirname(REG)
CACHE_ROOT = os.environ.get('TRADEDESK_CACHE_ROOT', '/var/lib/tradedesk-cache')
MINUTE_ROOT = '/mnt/nas/data/quantum/replay/ts-sorted/us_stocks_sip/minute_aggs_v1'
_CAT = {}
REMOTE = os.environ.get('REGISTRY_REMOTE', '').rstrip('/')


class RemoteError(RuntimeError):
    pass


REPLAY_BOOK = os.environ.get('REGISTRY_REPLAY_BOOK', '').strip()
REPLAY_BOOK_COMMIT = os.environ.get('REGISTRY_REPLAY_BOOK_COMMIT', '').strip()   # '<repo> <sha>' or '<sha>' of the replayed book
READS = []


def _reg_v0():
    p = os.environ.get('QF_REGISTRY_V0') or os.path.join(REG, 'registry_v0.json'); m = os.path.getmtime(p)
    if _CAT.get('v0m') != (p, m):
        r = json.load(open(p))
        _CAT.update(v0m=(p, m), v0={e['name']: e for e in r['datasets']}, v0gen=r['generation'])
    return _CAT['v0']


def _row_fields_gate(name, p):
    """stamping.row_fields (quantum-navigator 12-19 f4b85c33 + ea8b302f, plan:P20): those columns are served with their row,
    before the capture that first held them, only while tools/row_fields_gate.py has a PASSING receipt for these exact bytes.
    No receipt or a failing one raises visible.NoRule naming the dataset: never a silent fallback. Cached per (path, mtime, size)."""
    e = _reg_v0().get(name) or {}
    if not (e.get('stamping') or {}).get('row_fields') or not os.path.isfile(p): return
    st = os.stat(p); k = ('rfg', p, st.st_mtime_ns, st.st_size)
    if _CAT.get(k): return
    import importlib.util
    sp = importlib.util.spec_from_file_location('row_fields_gate', os.path.join(REG, 'tools', 'row_fields_gate.py'))
    m = importlib.util.module_from_spec(sp); sp.loader.exec_module(m)
    m.require(name, p); _CAT[k] = True


def _qf_registry():
    import sys
    qp = os.environ.get('QF_PIPELINE', '/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline')
    if qp not in sys.path: sys.path.insert(0, qp)
    from qfdata.asof import registry as R
    return R


def _licence(name, e):
    """(licence or None, commit, sha256 of its text, why refused or None). Fail closed: a missing or unreadable commit or
    file, a licence that fails the qfdata licence schema, or one whose entry_sha256 is not entry_sha256(e) is no licence."""
    import hashlib, subprocess
    src = os.environ.get('REGISTRY_LICENCES', '')
    if not src: return None, None, None, 'REGISTRY_LICENCES unset'
    repo, _, commit = src.partition('@')
    try:
        # one file per (dataset, book): licences/<name>/<book>.json, else the single-scope licences/<name>.json (quantum-reviewer 11-28)
        cands = ([f'{name}/{REPLAY_BOOK}.json'] if REPLAY_BOOK else []) + [f'{name}.json']
        if commit:
            for rel in cands:
                r = subprocess.run(['git', '-C', repo, 'show', f'{commit}:licences/{rel}'], capture_output=True, text=True, timeout=60)
                if not r.returncode: break
            if r.returncode: return None, commit, None, f'git show {commit}:licences/{cands[-1]} failed: {r.stderr.strip()[:160]}'
            txt = r.stdout
        else:
            rel = next((c for c in cands if os.path.exists(os.path.join(repo, c))), cands[-1])
            txt = open(os.path.join(repo, rel)).read()
        sha = hashlib.sha256(txt.encode()).hexdigest()
        lic = json.loads(txt)
        R = _qf_registry()
        import jsonschema
        jsonschema.validate(lic, R.LICENCE_SCHEMA)
    except Exception as x:   # noqa: BLE001 - any failure to read or validate is no licence, never a pass
        return None, commit or None, None, f'unreadable or invalid licence: {type(x).__name__}: {str(x)[:160]}'
    if lic.get('dataset') != name: return None, commit or None, sha, f'licence names {lic.get("dataset")}'
    if lic['entry_sha256'] != R.entry_sha256(e):
        return None, commit or None, sha, f'entry_sha256 {lic["entry_sha256"][:12]} != current entry {R.entry_sha256(e)[:12]}'
    return lic, commit or None, sha, None


def _ev_utc(e, d):
    c = e['event_time_col']   # 11-27: regime_label_* parquet carries date as the pandas index, not a column
    et = d[c] if c in d.columns else pd.Series(d.index.get_level_values(c), index=d.index)
    return pd.to_datetime(et, unit='ns', utc=True) if pd.api.types.is_integer_dtype(et) else \
        pd.to_datetime(et.astype(str).str[:10]).dt.tz_localize('America/New_York').dt.tz_convert('UTC')


def _et_midnight(day):
    return pd.Timestamp(day).tz_localize('America/New_York').tz_convert('UTC')


def _book_licence(name, e):
    """(lic, commit, sha, why, scope, covered tickers) for REPLAY_BOOK; lic None and covered empty unless the licence is valid
    for this entry, this book and this book commit."""
    lic, commit, sha, why = _licence(name, e)
    sc = (lic or {}).get('scope') or {}
    if lic and sc.get('book') != REPLAY_BOOK:
        why = f'licence scope book {sc.get("book")!r} is not {REPLAY_BOOK!r}'; lic = None
    if lic and not sc:
        why = 'licence has no scope'; lic = None
    if lic and sc.get('book_commit'):   # materiality was measured on that commit: unknown or different => refused
        want, have = sc['book_commit'].split()[-1], (REPLAY_BOOK_COMMIT.split() or [''])[-1]
        if not have:
            why = f'licence is for book commit {sc["book_commit"]!r}; REGISTRY_REPLAY_BOOK_COMMIT unset'; lic = None
        elif len(have) < 7 or not (have.startswith(want) or want.startswith(have)):
            why = f'licence is for book commit {sc["book_commit"]!r}, run is {REPLAY_BOOK_COMMIT!r}'; lic = None
    covered = set(sc.get('tickers') or []) if lic else set()
    return lic, commit, sha, why, sc, covered


def unsafe_exempt(name, d):
    """Rows of d whose unsafe_fields a valid book licence releases (quantum-reviewer 11-27: nulls by default, a licensed book's
    licensed tickers get the fields from scope.from on). None outside replay or with no licence."""
    if not REPLAY_BOOK or d.empty: return None
    e = _reg_v0().get(name)
    if e is None: return None
    lic, commit, sha, why, sc, covered = _book_licence(name, e)
    kc = (e.get('key') or [None])[0]
    if not covered or kc not in d.columns: return None
    return d[kc].isin(covered) & (_ev_utc(e, d) >= _et_midnight(sc['from']))


def lane_invalid(name):
    """Why name may not be read in replay right now, or None: watchdog integrity FAIL (lane_state.json) or a reviewer
    revocation (revoked.json), both in data/registry. Checked on every replay read, whatever gen the run pinned."""
    out = []
    for f, k in (('lane_state.json', 'failed'), ('revoked.json', 'revoked')):
        p = os.path.join(os.environ.get('REGISTRY_LANE_STATE_DIR') or REG, f)
        try:
            m = os.path.getmtime(p)
        except OSError:
            continue
        m = (m, os.path.getsize(p))
        if _CAT.get('ls_' + f, (None,))[0] != m:
            try:
                _CAT['ls_' + f] = (m, json.load(open(p)).get(k, {}))
            except ValueError:
                _CAT['ls_' + f] = (m, {'*': {'detail': f + ' unreadable'}})
        v = _CAT['ls_' + f][1]
        hit = v.get(name) or v.get('*')
        if hit:
            out.append('%s %s' % (k, hit.get('check') or hit.get('receipt') or hit.get('detail', '')))
    return '; '.join(out) or None


def _replay_clamp(name, d):
    """The replay file door's window (gate f): rows before pit_from dropped, except key values a valid licence for this book
    covers, from its scope.from on. A no-op unless REGISTRY_REPLAY_BOOK."""
    import visible
    e = _reg_v0().get(name)
    if e is None:
        raise visible.NoRule(f'{name}: replay: not in registry file v0, so no window can be granted (rule 11)')
    bad = lane_invalid(name)
    if bad:
        raise visible.NoRule(f'{name}: replay: lane invalid now ({bad}); pinning a registry gen does not keep a failed or revoked lane readable')
    lic, commit, sha, why, sc, covered = _book_licence(name, e)
    pf = e.get('pit_from')
    if pf is None and not covered:
        raise visible.NoRule(f'{name}: replay: pit_from null and no licence for book {REPLAY_BOOK} ({why})')
    kc = e['key'][0]
    t = _ev_utc(e, d) if len(d) else pd.Series([], dtype='datetime64[ns, UTC]')
    keep = pd.Series(False, index=d.index)
    if covered and kc in d.columns:
        keep |= d[kc].isin(covered) & (t >= _et_midnight(sc['from']))
    if pf is not None:
        keep |= t >= _et_midnight(pf)
    READS.append({'dataset': name, 'book': REPLAY_BOOK, 'registry_generation': _CAT.get('v0gen'), 'pit_from': pf,
                  'licence': f'licences/{name}.json' if lic else None, 'licence_commit': commit if lic else None,
                  'licence_sha256': sha if lic else None, 'licence_from': sc.get('from') if lic else None,
                  'book_commit': REPLAY_BOOK_COMMIT or None, 'licensed': sorted(covered), 'licence_refused': why, 'rows_dropped': int((~keep).sum())})
    return d[keep]


def _remote(path, body=None):
    import urllib.request, urllib.error, urllib.parse
    req = urllib.request.Request(REMOTE + path, data=None if body is None else json.dumps(body, default=str).encode(),
                                 headers={'Content-Type': 'application/json'}, method='GET' if body is None else 'POST')
    try:
        with urllib.request.urlopen(req, timeout=600) as r:
            return r.read(), r.headers.get('Content-Type', '')
    except urllib.error.HTTPError as x:
        msg = x.read().decode(errors='replace')[:2000]
        if x.code == 404 and path.startswith('/entry/'):
            raise KeyError(f'{urllib.parse.unquote(path[7:])} not in catalog (remote): {msg}')
        raise RemoteError(f'{path}: HTTP {x.code}: {msg}')


def _frame(b):
    import pyarrow as pa
    return pa.ipc.open_stream(pa.py_buffer(b)).read_all().to_pandas()


def catalog():
    """Every catalog entry (list of dicts)."""
    if REMOTE:
        return json.loads(_remote('/catalog')[0])['datasets']
    import visible
    return visible.read_catalog(os.path.join(REG, 'catalog.json'))[1]


def entry(name):
    if REMOTE:
        import urllib.parse
        if name not in _CAT.setdefault('r', {}):
            _CAT['r'][name] = json.loads(_remote('/entry/' + urllib.parse.quote(name, safe=''))[0])
        return _CAT['r'][name]
    p = os.path.join(REG, 'catalog.json')
    try: m = os.path.getmtime(p)
    except OSError: m = None
    if _CAT.get('m') != m or m is None:
        import visible
        m, ds = visible.read_catalog(p)
        _CAT.update(m=m, d={e['name']: e for e in ds})
    if name not in _CAT['d'] and name + '/' in _CAT['d']:   # registry names drop a directory dataset's trailing '/' (p4q 11-26)
        name += '/'
    if name not in _CAT['d']:
        raise KeyError(f'{name} not in catalog.json; search with find.py')
    return _CAT['d'][name]


def path(name):
    """Readable path for a dataset: the node-local cache copy if present, else the NAS path."""
    if REMOTE:
        raise RemoteError(f'{name}: REGISTRY_REMOTE is set; there are no files to open, use load()')
    e = entry(name); p = e.get('path') or ''
    if ('<' in p or 'YYYY' in p) and e.get('lane_root') and os.path.isdir(e['lane_root']):   # per-day lane template (day=<DAY>/part.parquet, YYYY/MM/YYYY-MM-DD.parquet): read the lane root
        return e['lane_root']
    if p and not os.path.isabs(p): p = os.path.join(DATA, p)
    if p.endswith('/*.parquet') and '*' not in p[:-10]: p = p[:-10]   # every file of one folder (qd__borrow_daily_v1, dv20_rth_pit_v1): read the folder
    if e.get('node_cache') and p:
        c = CACHE_ROOT + p
        if os.path.exists(c): return c
    return p



_OPS = {'=': 'eq', '==': 'eq', '!=': 'ne', '<': 'lt', '<=': 'le', '>': 'gt', '>=': 'ge'}


_SKIP = ['.', '_', 'manifest.json']   # pyarrow's default skips plus a manifest.json beside each day's parquet (symphony_group_letters_time5m_v1, 12-23)
_DATED = __import__('re').compile(r'\d{4}-\d{2}-\d{2}')


def _read(p, cols=None, filters=None):
    """parquet, or an append-only JSON-lines feed (apis raw feeds, 11-21): read in chunks, columns projected and
    filters (pyarrow-style [(col, op, value)], op in = != < <= > >= in) applied per chunk. Values stay as written
    (no dtype or date inference); visible.py parses the clocks."""
    if not p.endswith('.jsonl') and any(op == 'in' and len(v) == 0 for _, op, v in (filters or [])):
        # ('in', []) matches nothing, and pyarrow rejects it (null-typed value set; thread-tradedesk-23 11-26): empty frame, schema kept
        import pyarrow.dataset as ds
        sch = ds.dataset(p, format='parquet', partitioning=ds.HivePartitioning.discover(infer_dictionary=True) if os.path.isdir(p) else None, ignore_prefixes=_SKIP).schema
        return sch.empty_table().select([c for c in (cols or sch.names) if c in sch.names]).to_pandas()
    if not p.endswith('.jsonl') and not os.path.isdir(p):
        return pd.read_parquet(p, columns=cols, filters=filters or None)   # single file: row-group pruning already bounds it
    if not p.endswith('.jsonl'):
        # directory: streaming dataset scan (thread-tradedesk-11 11-26: pd.read_parquet on the pit_v1 directory with a ticker filter
        # peaked at 1,417 MiB; this scan, batched with readahead 1 on the system pool, at 299 MiB): filters become one
        # dataset expression, columns are projected, and only matching batches are materialised. Measured server5: 1,171 -> 511 MiB, same frame.
        import pyarrow as pa, pyarrow.dataset as ds, pyarrow.parquet as pq
        pool = pa.system_memory_pool()
        src, part = p, ds.HivePartitioning.discover(infer_dictionary=True)
        if not any('=' in x.name for x in os.scandir(p) if x.is_dir()):
            # dated-file lane (YYYY/MM/YYYY-MM-DD.parquet; stock_day_aggs_final_v1, thread-tradedesk-116 11-26): one file per date,
            # '<stem>@<stamp>.parquet' revisions skipped (superseded), files pruned by any filter on 'date' against the stem
            import glob
            fs = [f for f in glob.glob(os.path.join(p, '**', '*.parquet'), recursive=True) if '@' not in os.path.basename(f)]
            for c_, op, v in filters or []:
                if c_ == 'date' and op in _OPS and op not in ('!=', 'in'):
                    # only files whose stem IS a date are pruned (pit_v1 is YYYY.parquet: kept, rows filtered below; thread-tradedesk-5 11-26)
                    fs = [f for f in fs if not _DATED.fullmatch(os.path.basename(f)[:10])
                          or getattr(os.path.basename(f)[:10], f'__{_OPS[op]}__')(str(v)[:10])]
            for c_, op, v in filters or []:   # files under a dated DIRECTORY (alpaca_assets_intraday_pit_v1 <YYYY-MM-DD>/<HHMM>.parquet): prune by that dir
                if c_ == 'date' and op in _OPS and op not in ('!=', 'in'):
                    fs = [f for f in fs if not _DATED.fullmatch(os.path.basename(os.path.dirname(f))[:10])
                          or getattr(os.path.basename(os.path.dirname(f))[:10], f'__{_OPS[op]}__')(str(v)[:10])]
            src, part = sorted(fs), None
            if not src:
                return pd.DataFrame(columns=list(cols or []))
            if filters and any(c_ == 'date' for c_, _, _ in filters) and 'date' not in pq.read_schema(src[-1]).names:
                filters = [f for f in filters if f[0] != 'date']   # the date lives only in the path (pruned above), not as a column
        sch = None
        if part is None and len(src) > 1:   # dated files whose newer days added columns (regime_atlas_codes_fwdlog_v1 Symphony C/S/Y/U, massive 11-27):
            try:                             # ds.dataset takes the FIRST file's schema and silently drops the rest; unify first + last
                sch = pa.unify_schemas([pq.read_schema(f) for f in (src if len(src) <= 60 else [src[0], src[-1]])], promote_options='permissive')   # all files when few (a middle-year file can add superseded_utc)
                sch = pa.schema([f for f in sch if f.name != '__index_level_0__'], metadata=None)
            except Exception:
                sch = None
        t = ds.dataset(src, format='parquet', partitioning=part, schema=sch, ignore_prefixes=_SKIP).to_table(columns=list(cols) if cols is not None else None,
                                                     filter=pq.filters_to_expression(filters) if filters else None,
                                                     batch_size=65536, fragment_readahead=1, batch_readahead=1, memory_pool=pool)
        return t.to_pandas(memory_pool=pool)
    parts = []
    with pd.read_json(p, lines=True, chunksize=200_000, dtype=False, convert_dates=False) as it:
        for ch in it:
            for c, op, v in (filters or []):
                if c not in ch.columns: ch = ch.iloc[:0]; break
                ch = ch[ch[c].isin(list(v))] if op == 'in' else ch[getattr(ch[c], _OPS[op])(v)]
            if cols is not None:
                ch = ch.reindex(columns=list(cols))
            parts.append(ch)
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=list(cols or []))

RUN_RECEIPT = os.environ.get('REGISTRY_RUN_RECEIPT', '').strip()


def _receipt_path():
    """Where load() appends one JSON line per call (alpaca 11-28, plan:P7): $REGISTRY_RUN_RECEIPT, else, in a replay
    (REGISTRY_REPLAY_BOOK set), receipts_r0/<book>/loads-<UTC date>.jsonl here; else nowhere."""
    if RUN_RECEIPT: return RUN_RECEIPT
    if REPLAY_BOOK:
        return os.path.join(REG, 'receipts_r0', REPLAY_BOOK, 'loads-%s.jsonl' % pd.Timestamp.now(tz='UTC').strftime('%Y%m%d'))
    return None


def _log_load(name, cols, asof, d, err):
    p = _receipt_path()
    if not p: return
    try:
        e = _reg_v0().get(name.rstrip('/')) or {}; gen = _CAT.get('v0gen')   # pit_from as the registry file states it
    except Exception:
        e, gen = {}, None
    rec = {'ts': pd.Timestamp.now(tz='UTC').isoformat(), 'book': REPLAY_BOOK or None, 'book_commit': REPLAY_BOOK_COMMIT or None,
           'dataset': name, 'asof': None if asof is None else str(asof), 'cols_requested': None if cols is None else list(cols),
           'cols': None if d is None else [str(c) for c in d.columns], 'rows': None if d is None else int(len(d)),
           'pit_from': e.get('pit_from'), 'gen': gen, 'pid': os.getpid(), 'error': err,
           'nulled_by_rule': None if d is None else (d.attrs.get('nulled_by_rule') or None),
           'licence': None if d is None else d.attrs.get('licence')}
    line = (json.dumps(rec, default=str) + '\n').encode()
    try:
        os.makedirs(os.path.dirname(p) or '.', exist_ok=True)
        fd = os.open(p, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o664)
        try:
            os.write(fd, line); os.fsync(fd)
        finally:
            os.close(fd)
    except OSError as x:   # never fatal: replay pods mount data/registry read-only (alpaca 11-28); set REGISTRY_RUN_RECEIPT to a RW path
        import sys; print(f'load: receipt write failed ({p}): {x}', file=sys.stderr)


def load(name, cols=None, filters=None, asof=None):
    """Every call appends {dataset, cols, rows, pit_from, gen, ...} to the run receipt (_receipt_path), errors included."""
    try:
        d = _load(name, cols, filters, asof)
    except Exception as x:
        _log_load(name, cols, asof, None, f'{type(x).__name__}: {x}'[:500]); raise
    _log_load(name, cols, asof, d, None)
    return d


def _refuse_early(name, asof):
    """Catalog asof_refuse_before = the first instant (ET midnight) at which a row of the dataset is visible: an earlier
    as-of read raises visible.NoRule instead of returning an empty frame that reads as 'no members' (levinv_etfs_asof_v1,
    quantum-reviewer 8f7e30d2: the vendor's dated endpoint is sparse before 2016-10-31)."""
    try:
        rb = entry(name).get('asof_refuse_before')
    except Exception:
        return
    if not rb: return
    ta = pd.Timestamp(asof); ta = ta.tz_localize('America/New_York') if ta.tz is None else ta
    if ta < pd.Timestamp(rb).tz_localize('America/New_York'):
        import visible
        raise visible.NoRule(f'{name}: as-of {asof} is before {rb} 00:00 ET, the first instant a row is visible; read refused')


_FCOLS = {}


def _file_cols(p):
    """Column names in a parquet file, or the union over a directory lane's files (all of them up to 60, else first and
    last): the as-of projection must keep superseded_utc / retracted_utc when ANY file carries them (11-29: a directory
    lane such as stock_day_aggs_unadj_pit_v1 used to drop them, so a superseded row and its replacement both passed)."""
    if p in _FCOLS: return _FCOLS[p]
    import glob, pyarrow.parquet as pq
    out = set()
    try:
        if p.endswith('.parquet'): fs = [p]
        elif os.path.isdir(p):
            fs = sorted(f for f in glob.glob(os.path.join(p, '**', '*.parquet'), recursive=True) if '@' not in os.path.basename(f))
            fs = fs if len(fs) <= 60 else fs[:1] + fs[-1:]
        else: fs = []
        for f in fs: out |= set(pq.read_schema(f).names)
    except Exception:
        pass
    _FCOLS[p] = out
    return out


def _load(name, cols=None, filters=None, asof=None):
    if asof is not None and not REMOTE: _refuse_early(name, asof)
    if REMOTE:
        a = None if asof is None else (asof if isinstance(asof, str) else pd.Timestamp(asof).isoformat())
        return _frame(_remote('/load', {'name': name, 'cols': None if cols is None else list(cols),
                                        'filters': None if not filters else [list(f) for f in filters], 'asof': a})[0])
    if asof is not None and entry(name).get('load_via') == 'store_door':   # quantum-data bc5922ac 12-27: the store's served times
        d = _store_asof(name.rstrip('/'), cols, filters, asof)
        if d is not None: return _replay_clamp(name.rstrip('/'), d).reset_index(drop=True) if REPLAY_BOOK else d
    if asof is not None and entry(name).get('asof_via') == 'adjusted_asof':
        return _adj_asof(name, cols, filters, asof)
    if asof is not None and entry(name).get('asof_via') == 'cik_snapshot':
        d = _cik_asof(cols, filters, asof)
        return _replay_clamp('cik_ticker_map', d).reset_index(drop=True) if REPLAY_BOOK else d
    if asof is not None and entry(name).get('asof_via') == 'file_snapshot':
        d = _file_snap_asof(name, cols, filters, asof)
        return _replay_clamp(name.rstrip('/'), d).reset_index(drop=True) if REPLAY_BOOK else d
    if asof is not None:
        import visible
        try: visible.rule(name)
        except visible.NoRule as x:
            if 'file-level' not in str(x): raise
            d = _file_rule_asof(name, cols, filters, asof)   # asof_basis=file (borrow_est_v0_daily, thread-tradedesk-105 11-30)
            return _replay_clamp(name.rstrip('/'), d).reset_index(drop=True) if REPLAY_BOOK else d
    src = name; cmap = {}
    if asof is not None:   # as-of reads go to the rebuilt twin when it is a drop-in; a non-drop-in twin raises visible.NoRule
        import visible; name = visible.twin(name); cmap = entry(src).get('asof_col_map') or {} if name != src else {}
    e = entry(name); p = path(name)
    if e.get('asof_via') == 'vintage_dir':   # vintage=<UTC stamp>/<file> folders (symphony_codes12, quantum-data 11-28 af147974): one vintage per read
        p = _vintage_pick(name, e, p, asof)
    if not (p.endswith('.parquet') or p.endswith('.jsonl') or os.path.isdir(p)):
        raise ValueError(f'{name}: not a parquet or jsonl ({p or e.get("source")}); read it directly')
    filters = list(filters or [])
    if asof is not None:
        # ONE rule, in visible.py (Ben #quantum-navigator 11-18 10:23): max(first_available, close of the cadence period).
        # Raises visible.NoRule for a dataset with no asof_cadence / availability: never falls back to the live file.
        import visible
        r = visible.rule(name)
        lf = r.get('long_format') or {}; sa = e.get('split_adjust') or {}
        need = [c for x in (r['avail_col'], r['period_col'], lf.get('field'), lf.get('value'), r.get('latest_per'),
                            [sa['date_col'], 'ticker'] if sa else None, list((r.get('field_avail') or {}).values())) for c in (x if isinstance(x, list) else [x]) if c]
        need = list(dict.fromkeys(need))   # field_avail maps many fields to one stamp column: a repeated name made a 2-D column (earnings_ah_panel_v1 with cols=, 12-08)
        want = list(cols) if cols is not None else None
        have = {c for c, _ in e['columns']} if isinstance(e.get('columns'), list) else set()   # lane entries carry columns as prose
        if cols is not None:   # source-only columns: mapped to a twin column (asof_col_map) or returned as null
            lc = have | _file_cols(p)   # the file's own columns count too: an entry whose column list predates a rebuild must not drop a new column (total_returns_daily_v1 prev_ticker/gap_rule, thread-tradedesk-109 11-30)
            cols = [cmap.get(c, c) for c in cols if cmap.get(c, c) in lc or not have]
            cols = cols + [c for c in need if c not in cols and (c in lc or not c.startswith('_'))]   # '_'-prefixed field_avail stamps are rule sentinels, not columns (benzinga_earnings_full _vendor_current_no_rule, 12-08); window-close columns (visible._open_at): a projection that drops them serves superseded rows
            cols = cols + [c for c in visible.CLOSE_COLS if c not in cols and c in lc]
        if os.path.isdir(p) and 'YYYY' in str(e.get('path')):   # a dated-file lane: files dated after the as-of date cannot be visible
            filters = filters + [('date', '<=', pd.Timestamp(asof).strftime('%Y-%m-%d'))]
        if e.get('asof_via') == 'capture':   # served by capture (quantum-reviewer 11-27, benzinga_earnings_vintages_v1): rows come only from
            import asof as _asof                # the newest snapshot capture whose landing record (capture_at = file write time) is <= asof
            ta = pd.Timestamp(asof); ta = ta.tz_localize('America/New_York') if ta.tz is None else ta   # naive = ET, as visible.py
            rc = _asof.resolve(name, ta.isoformat())
            if not rc.get('path') or rc.get('row_filter'):
                raise visible.NoRule(f"{name}: served by capture and none is usable at {asof}: {rc.get('reason')}")
            p = rc['path']
        _row_fields_gate(name, p)
        try:
            d = _read(p, cols, filters)
        except NotImplementedError:   # pyarrow.ArrowNotImplementedError: the dated-file 'date' filter is a string and the column is date32
            import datetime as _dt     # (regime_atlas_codes_fwdlog_v1, date=<D>.parquet, massive 11-27); retry with a date value
            filters = [(c_, op, _dt.date.fromisoformat(v) if c_ == 'date' and isinstance(v, str) and len(v) == 10 else v) for c_, op, v in filters]
            d = _read(p, cols, filters)
        if any(n is not None for n in d.index.names):   # a column stored as the pandas index (regime_label_factor_v1 'date', thread-tradedesk-113 11-30) is a column to the rule
            d = d.reset_index()
        d = visible.visible(name, d, asof, exempt=lambda x: unsafe_exempt(name, x))
        lic = d.attrs.get('licence')
        nb = dict(d.attrs.get('nulled_by_rule') or {})   # tradedesk 11-30: a rule-nulled column is reported, never silent
        if nb:
            import warnings; warnings.warn(f'load({name!r}, asof={asof}): values nulled by the as-of rule (not missing data): {nb}', stacklevel=2)
        if REPLAY_BOOK: d = _replay_clamp(name, d)
        d = d.reset_index(drop=True)
        if sa: d = _split_adjust(d, sa, asof)
        for a, b in cmap.items():
            if a not in d.columns: d[a] = d[b] if b in d.columns else pd.NA
        d = d[[c for c in want if c in d.columns] + [c for c in d.columns if c not in want]] if want else d
        d.attrs['nulled_by_rule'] = nb
        if lic: d.attrs['licence'] = lic
        return d
    return _read(p, cols, filters)


def _store_asof(name, cols, filters, asof):
    """As-of read of a table the as-of store serves by its own times (catalog load_via=store_door; the 11 Benzinga and guidance tables,
    thread-quantum-data-11 bc5922ac 12-27). Their catalog rule stamps a row with our download or the vendor's last edit; the store serves it
    at its report. Served time, deletions, field_avail and unsafe_fields come from the store door itself, never from a copy here.
    One row per report (load_versions=all: every version): the newest version visible at asof, per latest_per, else report_visible.id or the key with benzinga_id, else the key with event_time.
    filters apply after that pick. Extra column: available_basis. None = no store on this host: the caller falls back to the catalog rule,
    whose times are later, never earlier."""
    import warnings, visible, pyarrow as pa
    os.environ.setdefault('QF_REGISTRY_V0', os.path.join(REG, 'registry_v0.json'))   # the door reads the registry this load.py stands beside
    try:
        _qf_registry(); from qfdata.asof import store_door as D
        have = os.path.exists(os.path.join(D._store_dir(name), 'versions.parquet'))
    except Exception as x:   # noqa: BLE001 - no pipeline code or no store mount here
        D, have = x, False
    if not have:
        warnings.warn(f'load({name!r}, asof={asof}): the as-of store is not readable here; rows carry the catalog rule, later than the store', stacklevel=4)
        return None
    e = D.entry(name); st = e.get('stamping') or {}; t = pd.Timestamp(asof)
    t = t.tz_localize('America/New_York') if t.tz is None else t; ns = int(t.value)
    if e.get('pit_from') and ns < int(D.day_ns(e['pit_from'])):
        raise visible.NoRule(f"{name}: as-of {asof} is before pit_from {e['pit_from']}; read refused")
    con = D._con(); src = D._src(name, basis=True); q = lambda c: '"' + c.replace('"', '""') + '"'
    allc = [r[0] for r in con.execute(f'describe select * from {src}').fetchall()]
    own = {'event_time', 'visible_at', 'seq', 'version', 'deleted', 'first_held_ns', 'door_basis'}   # the store's own columns
    pay = [c for c in allc if c not in own]
    ident = [c for c in (st.get('latest_per') or (st.get('report_visible') or {}).get('id') or e['key']) if c in allc]
    if st.get('latest_per'): pass   # the entry names the identity itself: a replaced pick is not a second row
    elif 'benzinga_id' in pay:
        if 'benzinga_id' not in ident: ident.append('benzinga_id')
    else: ident.append('event_time')   # no id column (benzinga_earnings_schedule): the door's own identity, key and event time
    w = f'select * from {src} where visible_at <= {ns} and visible_at < {D._PLANT_NS}'
    if 'deleted' in allc:   # a deletion retires the versions of its own key at or before it (store_door._plan)
        fk = ', '.join(q(c) for c in list(e['key']) + ['event_time'])
        w = f'select * from ({w}) qualify not coalesce(bool_or(deleted) over (partition by {fk} order by visible_at, seq rows between current row and unbounded following), false)'
    if entry(name).get('load_versions') != 'all':   # a vintages table (load_versions=all) returns every version visible at asof, as it always did
        w = f"select * from ({w}) qualify row_number() over (partition by {', '.join(q(c) for c in ident)} order by visible_at desc, seq desc) = 1"
    fa = st.get('field_avail') or {}; U = D.unsafe_cut(st, ns); nulls = set(U['cols']) if U else set()
    import re as _re
    hid = [c for c in pay if any(_re.match(rx, c) and c != col for rx, col in fa.items())]
    late, args = [], []
    for c, op, v in list(filters or []):
        if c not in pay: raise KeyError(f'{name}: filter column {c} is not in the store')
        if c in nulls or c in hid: late.append((c, op, v)); continue   # judged on the value served, below
        if op in ('in', 'not in'):
            v = list(v); w_ = f"{q(c)} {op} ({','.join('?' * len(v)) or 'null'})"; args += v
        else: w_ = f"{q(c)} {'=' if op == '==' else op} ?"; args.append(v)
        w = f'select * from ({w}) where {w_}'
    want = list(cols) if cols is not None else pay
    need = list(dict.fromkeys([c for c in want if c in pay] + [c for c, _, _ in late] + [c for c in fa.values() if c in pay] + ([U['col']] if U and U['col'] else [])))
    out = [(f'case when {D.unsafe_null_sql(U)} then null else {q(c)} end as {q(c)}' if c in nulls else q(c)) for c in need]
    d = con.execute(f"select {', '.join(out + ['visible_at'])} from ({w}) order by visible_at, seq", args).df()
    k = 0
    if U: k = int(D.unsafe_null_mask(U, d['visible_at'].to_numpy(), pa.array(d[U['col']].astype('string')) if U['col'] else None).to_numpy(zero_copy_only=False).sum())
    nb = {c: k for c in nulls & set(want)}
    for fields, g in D.field_avail_ns(st, d, need).values():
        m = (g < 0) | (g > ns)
        for c in fields:
            if c in d.columns: d[c] = d[c].mask(m); nb[c] = nb.get(c, 0) + int(m.sum())
    for c, op, v in late: d = d[d[c].isin(list(v))] if op == 'in' else d[~d[c].isin(list(v))] if op == 'not in' else d[getattr(d[c], _OPS[op])(v)]
    for c in want:
        if c not in d.columns: d[c] = pd.NA
    d = d[want].reset_index(drop=True); d.attrs['nulled_by_rule'] = {k: v for k, v in nb.items() if v}
    return d


def _vintage_pick(name, e, root, asof):
    """The vintage a read may use (asof_via=vintage_dir; symphony_codes12, massive/p9b 12-03): root/vintage=<YYYYMMDDTHHMMSSZ>/<vintage_file>
    is visible from max(that stamp, the file's mtime). An as-of read takes the newest vintage visible at asof and then applies the
    row rule (avail_col); asof=None takes the newest vintage on disk. No vintage visible -> visible.NoRule, never the live file."""
    import re as _re, visible
    fn = e.get('vintage_file') or ''
    t = pd.Timestamp.now(tz='UTC') if asof is None else pd.Timestamp(asof)
    t = t.tz_localize('America/New_York') if t.tz is None else t
    best = None; first = None
    for v in os.listdir(root):
        mm = _re.fullmatch(r'vintage=(\d{8}T\d{6}Z)', v); f = os.path.join(root, v, fn)
        if not mm or not os.path.isfile(f): continue
        vis = max(pd.Timestamp(mm[1]), pd.Timestamp(os.path.getmtime(f), unit='s', tz='UTC'))
        first = vis if first is None or vis < first else first
        if vis <= t and (best is None or vis > best[0]): best = (vis, f)
    bf = e.get('vintage_backfill')   # {'vintage': '<stamp>', 'note': ...}: before the first vintage, serve that rebuild by its row rule
    if best is None and isinstance(bf, dict) and first is not None and t < first:   # (backfill per spec B2, history_since = that stamp; navigator 0230b3a7, massive 12-03)
        f = os.path.join(root, f"vintage={bf['vintage']}", fn)
        if os.path.isfile(f): return f
    if best is None:
        raise visible.NoRule(f'{name}: no vintage visible at {t.isoformat()} (first vintage visible {first.isoformat() if first is not None else None})')
    return best[1]


def _split_adjust(d, sa, asof):
    """Put per-share fields on the share basis in force at asof (quantum-navigator 11-18): a value filed on date F is divided
    (per-share: EPS, DPS) or multiplied (share counts) by the product of split divisors with F < ex_date <= asof that are
    visible at asof, matching visible.adjusted_asof prices."""
    import visible
    if d.empty: return d
    f = visible.adjusted_asof(pd.DataFrame({'ticker': d['ticker'], 'date': d[sa['date_col']]}), asof)['adj_factor'].to_numpy()
    d = d.copy()
    for c in sa.get('per_share', []):
        if c in d: d[c] = d[c] / f
    for c in sa.get('share_counts', []):
        if c in d: d[c] = d[c] * f
    d['split_factor_applied'] = f
    return d


def _adj_asof(name, cols, filters, asof):
    """As-of read of stock_day_aggs_adj (asof_via=adjusted_asof, quantum-navigator 11-18): the unadjusted as-of twin,
    re-adjusted with only the splits visible at asof. Same columns as the live file; split_inferred is always False."""
    import visible
    src = entry(name).get('asof_from', 'stock_day_aggs_unadj')
    base = ['date', 'ticker', 'o', 'h', 'l', 'c', 'v', 'transactions']
    want = list(cols) if cols is not None else [c for c, _ in entry(name).get('columns', [])] or base + ['split_factor', 'split_inferred', 'o_adj', 'h_adj', 'l_adj', 'c_adj', 'v_adj']
    need = sorted({c.replace('_adj', '') for c in want if c in ('o_adj', 'h_adj', 'l_adj', 'c_adj', 'v_adj')} | {c for c in want if c in base} | {'date', 'ticker'})
    d = _load(src, cols=need, filters=filters, asof=asof)
    d = visible.adjusted_asof(d, asof).rename(columns={'adj_factor': 'split_factor'})
    d['split_inferred'] = False
    return d[[c for c in want if c in d.columns]].reset_index(drop=True)


def _file_snap_asof(name, cols, filters, asof):
    """As-of read of a dated-snapshot directory (asof_via=file_snapshot; ticker_ref_snapshots, p4q 11-26): <dir>/<S>.parquet is
    visible from max(S + snapshot_visible ET (entry field 'HH:MM'), the file's mtime): a file written late, or fetched after the
    fact, is visible only from when it was written (quantum-reviewer 11-26). Returns the newest visible file's rows plus
    snapshot_date (S) and available_utc (that instant, UTC ISO; added by this reader, not in the files). No visible file ->
    empty frame with those columns."""
    e = entry(name); h, m = map(int, str(e.get('snapshot_visible') or '23:59').split(':'))
    t = pd.Timestamp(asof); t = (t.tz_localize('America/New_York') if t.tz is None else t.tz_convert('America/New_York'))
    sd = path(name); pre = e.get('snapshot_prefix') or ''   # '<prefix><YYYY-MM-DD|YYYYMMDD>.parquet' (ff6_aqr_m_20261121, tradedesk 11-28)
    import re as _re
    stem = {}
    for f in os.listdir(sd):
        mm = _re.fullmatch(_re.escape(pre) + r'(\d{4})-?(\d{2})-?(\d{2})\.parquet', f)
        if mm: stem[f'{mm[1]}-{mm[2]}-{mm[3]}'] = f
    vis = lambda S: max(pd.Timestamp(S).tz_localize('America/New_York') + pd.Timedelta(hours=h, minutes=m),
                        pd.Timestamp(os.path.getmtime(os.path.join(sd, stem[S])), unit='s', tz='UTC').tz_convert('America/New_York'))
    days = sorted(S for S in stem if S <= t.date().isoformat())
    days = [S for S in days if vis(S) <= t]
    extra = ['snapshot_date', 'available_utc']
    fcols = None if cols is None else [c for c in cols if c not in extra]
    if not days:
        return pd.DataFrame(columns=list(cols) if cols is not None else [c for c, _ in e.get('columns', [])] + extra)
    S = days[-1]
    d = pd.read_parquet(os.path.join(sd, stem[S]), columns=fcols, filters=[f for f in (filters or []) if f[0] not in extra] or None)
    d['snapshot_date'] = S; d['available_utc'] = vis(S).tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%SZ')
    return (d[list(cols)] if cols is not None else d).reset_index(drop=True)


def _file_rule_asof(name, cols, filters, asof):
    """As-of read of a file-level lane (asof_basis=file, file_rule): the rows of the ONE newest file whose
    visible.visible_file(name, path) <= asof (thread-tradedesk-105 11-30; borrow_est_v0_daily). Adds file_date (the
    date in the file name) and available_utc (that file's visible instant, UTC ISO; added by this reader). No visible
    file -> empty frame with those columns."""
    import re as _re, visible
    e = entry(name)
    sd = e.get('lane_root') or os.path.dirname(str(e.get('path') or ''))
    if not os.path.isdir(sd): raise visible.NoRule(f'{name}: file-level lane has no readable directory ({sd})')
    t = pd.Timestamp(asof); t = (t.tz_localize('America/New_York') if t.tz is None else t.tz_convert('America/New_York'))
    day = t.date().isoformat(); stem = {}
    pre = _re.escape(str(e.get('file_prefix') or ''))   # vintage families sharing one dir: <prefix>YYYY-MM-DD.parquet (panel_full*, 12-01)
    for f in os.listdir(sd):
        mm = _re.fullmatch(pre + r'(\d{4})-?(\d{2})-?(\d{2})\.parquet', f)
        if mm and f'{mm[1]}-{mm[2]}-{mm[3]}' <= day: stem[f'{mm[1]}-{mm[2]}-{mm[3]}'] = f
    extra = ['file_date', 'available_utc']
    for S in sorted(stem, reverse=True):
        v = visible.visible_file(name, os.path.join(sd, stem[S]))
        if v <= t:
            fcols = None if cols is None else [c for c in cols if c not in extra]
            d = pd.read_parquet(os.path.join(sd, stem[S]), columns=fcols, filters=[f for f in (filters or []) if f[0] not in extra] or None)
            d['file_date'] = S; d['available_utc'] = v.tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%SZ')
            d = _file_unsafe(name, e, d, v)
            return (d[list(cols)] if cols is not None else d).reset_index(drop=True)
    return pd.DataFrame(columns=list(cols) if cols is not None else extra)


def _file_unsafe(name, e, d, v):
    """unsafe_fields on a file-level lane (massive/p0cb 12-02, panel_full fwd_ret label): the named columns are nulled on rows
    first available (the file's visible instant v) before `before`, or on rows whose `col` < `before` when col is set; before
    >= 2262 nulls every row. Rows a reviewer licence releases (unsafe_exempt) keep them. Nulled counts go to
    attrs['nulled_by_rule'] and a warning, never silent (tradedesk 11-30)."""
    uf = e.get('unsafe_fields')
    if not isinstance(uf, dict) or not any(c in d.columns for c in uf.get('fields', [])): return d
    b = str(uf.get('before') or '9999-12-31'); d = d.copy()
    if b[:4] >= '2262': bad = pd.Series(True, index=d.index)
    elif uf.get('col') and uf['col'] in d.columns: bad = d[uf['col']].astype(str).str[:10] < b[:10]
    else: bad = pd.Series(v < (pd.Timestamp(b).tz_localize('America/New_York') if pd.Timestamp(b).tz is None else pd.Timestamp(b)), index=d.index)
    ex = unsafe_exempt(name, d)
    if ex is not None: bad = bad & ~ex.reindex(d.index, fill_value=False).astype(bool)
    nb = {}
    for c in uf['fields']:
        if c in d.columns:
            k = int((bad & d[c].notna()).sum())
            if k: nb[c] = k
            d[c] = d[c].mask(bad)
    if nb:
        d.attrs['nulled_by_rule'] = nb
        import warnings; warnings.warn(f'load({name!r}): values nulled by the as-of rule (not missing data): {nb}', stacklevel=3)
    return d


def _cik_asof(cols, filters, asof):
    """As-of read of cik_ticker_map (asof_via=cik_snapshot, quantum-navigator T1 11-18): the cik<->ticker listing in the newest
    snapshot dated S < date(asof) (daily rule: a snapshot dated S is visible from S+1 00:00 ET). Daily files
    cik_ticker_snapshots/<S>.parquet from 2025-11-28, month-end ticker_snapshots_monthend before that (2003-09+), so a rename
    or delisting inside a month shows from the next month-end before 2025-11-28 (late, never early). Columns as cik_ticker_map:
    cik, ticker, name, type, active_last, first_snapshot (first snapshot <= S listing the pair), last_snapshot (= S), n_snapshots."""
    t = pd.Timestamp(asof); t = (t.tz_localize('America/New_York') if t.tz is None else t.tz_convert('America/New_York'))
    d0 = t.date().isoformat()
    sd = path('cik_ticker_snapshots/')
    daily = sorted(f[:10] for f in os.listdir(sd) if f.endswith('.parquet') and f[:10] < d0)
    me = path('ticker_snapshots_monthend')
    hist = pd.read_parquet(me, columns=['snap', 'cik', 'ticker'], filters=[('snap', '<', d0)]).dropna(subset=['cik'])
    if daily:
        S = daily[-1]
        cur = pd.read_parquet(os.path.join(sd, S + '.parquet')).rename(columns={'active': 'active_last'})
    else:
        if hist.empty: return pd.DataFrame(columns=['cik', 'ticker', 'name', 'type', 'active_last', 'first_snapshot', 'last_snapshot', 'n_snapshots'])
        S = hist.snap.max()
        cur = pd.read_parquet(me, columns=['cik', 'ticker', 'name', 'type', 'active_flag'], filters=[('snap', '=', S)]).rename(columns={'active_flag': 'active_last'})
    cur = cur.dropna(subset=['cik'])
    g = hist.groupby(['cik', 'ticker']).snap.agg(['min', 'size']).rename(columns={'min': 'first_snapshot', 'size': 'n_snapshots'}).reset_index()
    cur = cur.merge(g, on=['cik', 'ticker'], how='left')
    cur['first_snapshot'] = cur.first_snapshot.fillna(S); cur['n_snapshots'] = cur.n_snapshots.fillna(0).astype(int) + (1 if daily else 0)
    cur['last_snapshot'] = S
    for c_, op, v in filters or []:
        if op in ('=', '=='): cur = cur[cur[c_] == v]
        elif op == 'in': cur = cur[cur[c_].isin(list(v))]
    out = cur[['cik', 'ticker', 'name', 'type', 'active_last', 'first_snapshot', 'last_snapshot', 'n_snapshots']]
    return (out[list(cols)] if cols is not None else out).reset_index(drop=True)


def total_return(ticker, start=None):
    """Daily close-to-close TOTAL return for one ticker from stock_day_aggs_adj (split-adjusted c_adj) + dividends_all
    (cash on ex-date, rescaled by c_adj/c so it is in adjusted units). Index date (ex-date return includes the cash).
    Replaces the desk-local spy_tr() copies (macro score_g2, sniff recost_g2, finance). Starts 2003-09-10 for SPY;
    for SPY before that use spy_total_return_v1."""
    d = _load('stock_day_aggs_adj', cols=['date', 'c', 'c_adj'], filters=[('ticker', '=', ticker)]).drop_duplicates('date', keep='last')
    d['date'] = pd.to_datetime(d['date']).dt.tz_localize(None).dt.normalize()  # 'date' is a STRING column: slice after load
    if start: d = d[d.date >= pd.Timestamp(start) - pd.Timedelta(days=7)]  # a week of lead so the first return has its prior close
    v = load('dividends_all', cols=['ex_dividend_date', 'cash_amount'], filters=[('ticker', '=', ticker)])
    v = v.assign(date=pd.to_datetime(v.ex_dividend_date)).groupby('date').cash_amount.sum()
    d = d.set_index('date').sort_index(); d['div'] = v.reindex(d.index).fillna(0.0)
    r = ((d.c_adj + d['div'] * d.c_adj / d.c) / d.c_adj.shift() - 1).dropna().rename(ticker)
    return r[r.index >= pd.Timestamp(start)] if start else r


def minute_bars(day, tickers=None, cols=None):
    """day 'YYYY-MM-DD'; tickers list or None (whole market, ~1.9M rows); cols subset of
    ticker, volume, open, close, high, low, window_start (ns UTC), transactions."""
    if REMOTE:
        return _frame(_remote('/minute_bars', {'day': day, 'tickers': None if tickers is None else list(tickers),
                                               'cols': None if cols is None else list(cols)})[0])
    y, m, d = day.split('-'); p = f'{MINUTE_ROOT}/{y}/{m}/{d}.parquet'
    if not os.path.exists(p): raise FileNotFoundError(p)
    return pd.read_parquet(p, columns=cols, filters=[('ticker', 'in', list(tickers))] if tickers else None)
