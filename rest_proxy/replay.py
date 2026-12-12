"""The REST replay door on rest_proxy (spec v26 3.4, rules 11-14; engine plan Track A). The contract is quantum-feed's
qfdata/asof/replay_door.py, imported, never copied: admission, registration and the step client all live there.

  POST   /_replay/v0/runs              {run_id, book, window_start, window_end, step_url, step_token} -> {run_id, token}
  DELETE /_replay/v0/runs/<run_id>     header X-QF-Replay-Token
  GET    /_replay/v0/<vendor path>     admitted -> serve(); refused -> the Refusal's status and JSON body

Registration needs X-QF-Registrar-Token; the door holds only its sha256 ($REST_PROXY_REGISTRAR_SHA256). The token is in
/mnt/nas/data/.secrets/massive-replay-registrar.env (REGISTRAR_TOKEN), for the gate container only.
Registry: $QF_REGISTRY_V0 (registry file v0, re-read when its mtime moves) gives the generation and each dataset's
pit_from. Earlier generations stay servable (quantum-reviewer condition 7, alpaca 11-27: a run reads ONE gen start to end, so a
publish must not 409 running legs): the newest GENS_KEEP files in $QF_REGISTRY_GENS (<gen>.json, written at publish) are
loaded, and any other file there loads on demand when a request pins it; a request is admitted against the gen its
X-QF-Registry-Gen names. Only a gen with no file there gets 409. Validity is NOT frozen by the pin: a lane in lane_state.json (watchdog
integrity FAIL) or revoked.json (reviewer receipt) answers 451 lane_invalid on every gen.
Runs persist (quantum-navigator/alpaca 11-27: a restart dropped every run and ~14 legs died): each register/end rewrites
$REST_PROXY_RUNS_FILE (/state, server4-local, mode 600: it holds each run's step_token) atomically, and the door reloads it
at start, so a proxy restart keeps every registration.
serve() is $QF_REPLAY_SERVE when set; until then an admitted call answers 501 serve_not_built (never today's data).
"""
import importlib, json, os, sys, threading, time

QF = os.environ.get('QF_PIPELINE', '/qf')
if QF not in sys.path:
    sys.path.insert(0, QF)
from qfdata.asof import replay_door as D  # noqa: E402

REG_PATH = os.environ.get('QF_REGISTRY_V0', '/registry/registry_v0.json')
REGISTRAR_SHA256 = os.environ.get('REST_PROXY_REGISTRAR_SHA256', '')   # hash only; the token is the gate's (vault)
PREFIX = '/_replay/v0'
_lock = threading.Lock()
RUNS_FILE = os.environ.get('REST_PROXY_RUNS_FILE', '/state/replay_runs.json')


def _load_runs():
    import dataclasses
    try:
        rows = json.load(open(RUNS_FILE))
    except (OSError, ValueError):
        return {}
    names = {f.name for f in dataclasses.fields(D.Run)}
    return {r['run_id']: D.Run(**{k: v for k, v in r.items() if k in names}) for r in rows if isinstance(r, dict) and r.get('run_id')}


def _save_runs():
    """Call with _lock held. Atomic: tmp file created 600, then renamed over the old one."""
    import dataclasses
    tmp = RUNS_FILE + '.tmp'
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, 'w') as f:
        json.dump([dataclasses.asdict(r) for r in RUNS.values()], f)
    os.replace(tmp, RUNS_FILE)


RUNS = _load_runs()
_REG = {'m': None, 'gen': None, 'pit': {}}
GENS_DIR = os.environ.get('QF_REGISTRY_GENS', '/registry/gens')
GENS_KEEP = int(os.environ.get('QF_REGISTRY_GENS_KEEP', '8'))
LANE_DIR = os.environ.get('QF_LANE_STATE_DIR', os.path.dirname(REG_PATH))   # lane_state.json (watchdog) + revoked.json (reviewer receipts)
_LS = {}
_GENS = {}   # gen -> (loaded order, pit table)
_GSEEN = {'dir_m': None}
_TL = threading.local()   # the pit table of the gen the request in flight is pinned to


def _pit_ns(iso):
    from zoneinfo import ZoneInfo
    from datetime import datetime
    return int(datetime.fromisoformat(iso).replace(tzinfo=ZoneInfo('America/New_York')).timestamp()) * 1_000_000_000


def _pits(r):
    return {d['name']: (_pit_ns(d['pit_from']) if d.get('pit_from') else None) for d in r['datasets']}


def _keep(gen, pit):
    if gen not in _GENS:
        _GENS[gen] = (time.time_ns(), pit)
        for g in sorted(_GENS, key=lambda g: _GENS[g][0])[:-GENS_KEEP]:
            if g != _REG['gen']:
                _GENS.pop(g, None)


_GLOCK = threading.Lock()


def _seed_gens():
    """Load every <gen>.json in GENS_DIR not yet held. Under _GLOCK, and dir_m is set only AFTER the files are loaded: a request
    arriving while another thread is still loading waits for it instead of seeing a half-seeded set (11-30 12:36:22Z: a run pinned to
    ac2d6a43 got 409 generation in the first second after a restart, thread-alpaca-1)."""
    try:
        m = os.path.getmtime(GENS_DIR)
    except OSError:
        return
    if _GSEEN['dir_m'] == m:
        return
    with _GLOCK:
        if _GSEEN['dir_m'] == m:
            return
        _seed_files()
        _GSEEN['dir_m'] = m


def _gen_file(f):
    """(generation, pit table) of one gens/ file, or None. The file name is the gen it holds, full or its 12-hex archive name."""
    try:
        r = json.load(open(os.path.join(GENS_DIR, f)))
    except (OSError, ValueError):
        return None
    g = r.get('generation') or ''
    return (g, _pits(r)) if g.startswith(f[:-5]) and len(f) >= 17 else None


def _held(stem):
    return any(g.startswith(stem) for g in _GENS)


def _seed_files():
    """Load only the newest GENS_KEEP gens not yet held. Older gens load on demand (_load_gen) when a run pins one: parsing all
    ~280 files (~3 MB each) under _GLOCK on every gens/ change stalled every replay request 85-133 s and then evicted the older
    gens it had just parsed, so a run pinned to one got 409 generation (qe-obstacle 12-12 00:31Z, 03:04Z)."""
    fs = [f for f in os.listdir(GENS_DIR) if f.endswith('.json')]
    fs.sort(key=lambda f: os.path.getmtime(os.path.join(GENS_DIR, f)))
    stems = []
    for f in reversed(fs):   # newest first; a full name and its 12-hex archive name are one gen
        if not any(s.startswith(f[:-5]) or f[:-5].startswith(s) for s in stems):
            stems.append(f[:-5])
        if len(stems) >= GENS_KEEP:
            break
    for stem in reversed(stems):
        if not _held(stem):
            got = _gen_file(stem + '.json')
            if got:
                _keep(*got)


def _load_gen(gen):
    """A gen not held: load gens/<gen>.json or gens/<gen[:12]>.json, alone. It becomes the newest held gen."""
    with _GLOCK:
        if gen in _GENS:
            return
        for f in (gen + '.json', gen[:12] + '.json'):
            got = _gen_file(f) if len(gen) >= 12 else None
            if got and got[0] == gen:
                _keep(*got)
                return


def registry():
    try:
        m = os.path.getmtime(REG_PATH)
    except OSError:
        return None, {}
    if _REG['m'] != m:
        r = json.load(open(REG_PATH))
        _REG.update(m=m, gen=r['generation'], pit=_pits(r))
        _keep(_REG['gen'], _REG['pit'])
    return _REG['gen'], _REG['pit']


def registry_for(gen):
    """(generation, pit table) a request pinned to gen is admitted against: that gen when the door holds it, else the
    current one (admit then answers 409)."""
    cur = registry()
    _seed_gens()
    if gen and gen != cur[0] and gen not in _GENS:
        _load_gen(gen)
    if gen and gen != cur[0] and gen in _GENS:
        return gen, _GENS[gen][1]
    return cur


def lane_invalid(name):
    """Why a lane may not be served right now, or None, whatever gen the run pinned (quantum-reviewer 11-27: pinning freezes
    the entries, not their validity): a watchdog integrity FAIL in lane_state.json or a revocation in revoked.json.
    An unreadable file refuses every lane."""
    out = []
    for f, k in (('lane_state.json', 'failed'), ('revoked.json', 'revoked')):
        p = os.path.join(LANE_DIR, f)
        try:
            m = os.path.getmtime(p)
        except OSError:
            continue
        m = (m, os.path.getsize(p))
        if _LS.get(f, (None,))[0] != m:
            try:
                _LS[f] = (m, json.load(open(p)).get(k, {}))
            except ValueError:
                _LS[f] = (m, {'*': {'detail': f + ' unreadable'}})
        hit = _LS[f][1].get(name) or _LS[f][1].get('*')
        if hit:
            out.append('%s %s' % (k, hit.get('check') or hit.get('receipt') or hit.get('detail', '')))
    return '; '.join(out) or None


def pit_table():
    """pit table for serve(): the in-flight request's pinned gen (set by handle), else the current registry's."""
    return getattr(_TL, 'pit', None) or registry()[1]


def _j(status, obj, extra=None):
    return status, json.dumps(obj).encode(), dict(extra or {})


def handle(method, path, headers, body_bytes):
    """(status, body bytes, headers) for any path under /_replay/v0, plus a log dict (no secrets)."""
    rest = path[len(PREFIX):]
    if rest == '/runs' and method == 'POST':
        h = {k.lower(): v for k, v in headers.items()}
        try:
            run, tok = D.register(json.loads(body_bytes or b'null'), h.get(D.H_REGISTRAR.lower(), ''), REGISTRAR_SHA256)
        except D.BadRegistrar as e:
            return _j(403, {'refused': 'bad_registrar', 'message': str(e)}), {'code': 'bad_registrar'}
        except (ValueError, json.JSONDecodeError) as e:
            return _j(400, {'refused': 'bad_registration', 'message': str(e)}), {'code': 'bad_registration'}
        with _lock:
            RUNS[run.run_id] = run
            _save_runs()
        return _j(200, {'run_id': run.run_id, 'token': tok}), {'code': 'registered', 'run': run.run_id, 'stepped': bool(run.step_url)}
    if rest.startswith('/runs/') and method == 'DELETE':
        import hashlib, hmac, urllib.parse
        rid = urllib.parse.unquote(rest[len('/runs/'):])
        h = {k.lower(): v for k, v in headers.items()}
        run = RUNS.get(rid)
        if run is None:
            return _j(404, {'refused': 'unregistered_run'}), {'code': 'unregistered_run', 'run': rid}
        if not hmac.compare_digest(hashlib.sha256(h.get(D.H_TOKEN.lower(), '').encode()).hexdigest(), run.token_sha256):
            return _j(403, {'refused': 'bad_token'}), {'code': 'bad_token', 'run': rid}
        with _lock:
            RUNS.pop(rid, None)
            _save_runs()
        return _j(200, {'run_id': rid, 'ended': True}), {'code': 'ended', 'run': rid}
    gen, pit = registry_for({k.lower(): v for k, v in headers.items()}.get(D.H_GEN.lower(), ''))
    _TL.pit = pit
    vpath = rest or '/'
    tm = {'step_calls': 0, 'step_ms': 0}

    def _step(run):   # timed: a stalled replay GET is split into admission (step callback) vs serve in rest_calls.jsonl (12-12)
        t1 = time.time(); tm['step_calls'] += 1
        try:
            return D.step_http(run)
        finally:
            tm['step_ms'] += int((time.time() - t1) * 1000)
    t_adm = time.time()
    r = D.admit(method, vpath, headers, time.time_ns(), dict(RUNS), gen, pit, step=_step)
    tm['admit_ms'] = int((time.time() - t_adm) * 1000)
    _TL.timing = tm
    if isinstance(r, D.Refusal):
        return _j(r.status, r.body()), {'code': r.code, 'run': headers.get(D.H_RUN, '')}
    c = D.classify(r.path)
    bad = [(d, w) for d in (c[3] if c else ()) for w in [lane_invalid(d)] if w]
    if bad:
        return _j(451, {'refused': 'lane_invalid', 'rule': 14, 'status': 451, 'path': r.path, 'clock': '',
                        'message': '; '.join(f'{d}: {w}' for d, w in bad) + ' (a pinned gen does not keep a failed or revoked lane servable)'}), \
            {'code': 'lane_invalid', 'run': r.run}
    hdr = {D.H_CLASS: r.cls, D.H_RULE: r.rule_id, D.H_CLOCK_SOURCE: r.clock_source}
    mod = os.environ.get('QF_REPLAY_SERVE')
    if not mod:
        return _j(501, {'refused': 'serve_not_built', 'rule': 14, 'path': r.path,
                        'message': 'admitted, but the as-of answer is not built yet; refused rather than served as now'}, hdr), \
            {'code': 'serve_not_built', 'run': r.run, 'rule_id': r.rule_id}
    status, obj, h2 = importlib.import_module(mod).serve(r, headers.get('_query', ''))
    hdr.update(h2 or {})
    return _j(status, obj, hdr), {'code': 'served', 'run': r.run, 'rule_id': r.rule_id, 'clock_ns': r.clock_ns}


# seed the kept gens at import, before the listener takes requests (proxy.py imports this module at startup)
try:
    registry(); _seed_gens()
except Exception as _e:   # a bad gens dir must not stop the door; registry_for() retries per request
    print("replay: gen seed at import failed:", _e, flush=True)
