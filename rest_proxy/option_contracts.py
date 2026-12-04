"""Option contract reference for the REST replay door: GET /v3/reference/options/contracts[/<O:OCC>] as of a past session D.
massive/p0bn; ruling quantum-reviewer@3875c98 (probes/receipts/rule-option_contracts-asof-20261201.json), pit_from 2026-11-30:
  1. the ON-D CAPTURE is served where one exists: data/refdata/options_contracts/_captures/as_of=<D>/underlying=<U>.parquet,
     pulled on D (vendor ?as_of=D, every page). Visible only once the clock is at or after its pulled_at; earlier on D -> before_capture.
  2. otherwise the vendor as_of RE-PULL (data/refdata/options_contracts/as_of=<D>/underlying=<U>.parquet, pulled later), flagged
     MODELLED in the body ("modelled": true) and in X-QF-Asof-Stamp.
  3. the weekly probe (data/registry/builders/options_contracts_probe.py) re-pulls captures 7 d and 28 d old; any new/gone/changed
     contract writes data/refdata/options_contracts/_fallback_hold.json, and while it exists step 2 is refused (fallback_on_hold).
  D = as_of (YYYY-MM-DD), default the clock's ET date. D after the clock's date -> future_day; D before 2026-11-30 -> before_pit_from.
  List query: underlying_ticker (REQUIRED: the lane is per underlying), contract_type, expiration_date[.gte|.gt|.lte|.lt],
    strike_price[.gte|.gt|.lte|.lt], order asc|desc (default asc), sort ticker|expiration_date|strike_price (default ticker),
    limit (default 10, max 1000, as the vendor). expired=true is refused (captures hold contracts live on D only).
  Paging: next_url carries cursor=<offset> and the same query.
  Single contract: /v3/reference/options/contracts/O:<OCC>[?as_of=D] -> {"results": {...}} from the same file for its root.
Named refusals: underlying_required, expired_not_in_lane, future_day, before_pit_from, before_capture, fallback_on_hold,
  underlying_not_in_lane (no capture and no re-pull for D), contract_not_in_lane, bad_query, not_in_lane."""
import datetime as dt, json, os, re, urllib.parse
from zoneinfo import ZoneInfo

ET = ZoneInfo('America/New_York')
ROOT = os.environ.get('QF_OPTION_CONTRACTS', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/options_contracts')
PIT_FROM = dt.date(2026, 11, 30)
RX = re.compile(r'/v3/reference/options/contracts(?:/(O:[A-Z0-9.]+))?')
OCC = re.compile(r'O:([A-Z0-9.]{1,6}?)\d?(\d{6})([CP])(\d{8})')
DROP = ('source', 'tag', 'pulled_at', 'as_of')
LANE = 'options_contracts (massive REST /v3/reference/options/contracts?as_of=D)'


def _hdr(stamp):
    return {'X-QF-Lane': LANE, 'X-QF-Asof-Stamp': stamp}


def _ref(status, code, msg, **kw):
    return status, {'status': 'ERROR', 'refused': code, 'message': msg, **kw}, _hdr('refused')


def _clock_day(ns):
    return dt.datetime.fromtimestamp(ns / 1e9, ET).date()


def _pick(D, U, clock_ns):
    """(path, modelled, pulled_at) for underlying U on D, or a refusal tuple."""
    import pyarrow.parquet as pq
    cap = f'{ROOT}/_captures/as_of={D}/underlying={U}.parquet'
    if os.path.exists(cap):
        at = pq.read_table(cap, columns=['pulled_at']).column('pulled_at')[0].as_py()
        at_ns = int(dt.datetime.fromisoformat(at).timestamp()) * 10 ** 9
        if at_ns > clock_ns:
            return _ref(403, 'before_capture', f'{U} on {D}: the on-D capture was pulled at {at}, after the clock', day=str(D))
        return cap, False, at
    rp = f'{ROOT}/as_of={D}/underlying={U}.parquet'
    if os.path.exists(rp):
        if os.path.exists(f'{ROOT}/_fallback_hold.json'):
            return _ref(451, 'fallback_on_hold', f'{U} on {D}: no on-D capture, and the MODELLED re-pull fallback is on hold '
                        '(the weekly probe found a revision; quantum-reviewer rules before it is lifted)', day=str(D))
        at = pq.read_table(rp, columns=['pulled_at']).column('pulled_at')[0].as_py()
        return rp, True, at
    return _ref(404, 'underlying_not_in_lane', f'{U}: no capture and no re-pull for {D}', day=str(D))


def _rows(fp):
    import pyarrow.parquet as pq
    t = pq.read_table(fp)
    t = t.drop([c for c in DROP if c in t.column_names])
    out = t.to_pylist()
    for o in out:
        if isinstance(o.get('additional_underlyings'), str):
            o['additional_underlyings'] = json.loads(o['additional_underlyings'])
        for k in [k for k, v in o.items() if v is None]:
            del o[k]
    return out


def _num(v):
    return float(v)


def serve(r, query):
    m = RX.fullmatch(r.path)
    if not m:
        return _ref(404, 'not_in_lane', f'{r.path}: not an option contracts path')
    q = {k: v[-1] for k, v in urllib.parse.parse_qs(query or '', keep_blank_values=True).items()}
    try:
        D = dt.date.fromisoformat(q['as_of']) if q.get('as_of') else _clock_day(r.clock_ns)
        order = q.get('order', 'asc'); sort = q.get('sort', 'ticker'); limit = int(q.get('limit', 10)); cur = int(q.get('cursor', 0))
        if order not in ('asc', 'desc') or sort not in ('ticker', 'expiration_date', 'strike_price') or not 1 <= limit <= 1000 or cur < 0:
            raise ValueError('order asc|desc, sort ticker|expiration_date|strike_price, limit 1..1000')
    except (ValueError, KeyError) as e:
        return _ref(400, 'bad_query', str(e))
    if D > _clock_day(r.clock_ns):
        return _ref(403, 'future_day', f'as_of {D} is after the replay clock date {_clock_day(r.clock_ns)}')
    if D < PIT_FROM:
        return _ref(451, 'before_pit_from', f'as_of {D} is before pit_from {PIT_FROM} (quantum-reviewer@3875c98)', rule=12)
    if q.get('expired', 'false').lower() == 'true':
        return _ref(404, 'expired_not_in_lane', 'captures hold the contracts live on D (vendor default expired=false) only')

    tk = m.group(1)
    if tk:   # single contract
        mm = OCC.fullmatch(tk)
        if not mm:
            return _ref(400, 'bad_query', f'{tk}: not an OCC option ticker')
        roots = [mm.group(1)] + ([q['underlying_ticker']] if q.get('underlying_ticker') else [])
        for U in dict.fromkeys(roots):
            p = _pick(D, U, r.clock_ns)
            if len(p) == 3 and isinstance(p[0], int):
                if p[1].get('refused') == 'underlying_not_in_lane':
                    continue
                return p
            fp, mod, at = p
            hit = [o for o in _rows(fp) if o.get('ticker') == tk]
            if hit:
                body = {'status': 'OK', 'request_id': f'replay-{r.run}', 'as_of': str(D), 'results': hit[0]}
                if mod: body['modelled'] = True
                return 200, body, _hdr(('MODELLED vendor as_of re-pull' if mod else 'on-D capture') + f', pulled_at {at}')
        return _ref(404, 'contract_not_in_lane', f'{tk}: not in the contract list for {D} (give underlying_ticker= if its root differs)', day=str(D))

    U = q.get('underlying_ticker')
    if not U:
        return _ref(400, 'underlying_required', 'the replay lane is per underlying: give underlying_ticker=<U>')
    p = _pick(D, U, r.clock_ns)
    if isinstance(p[0], int):
        return p
    fp, mod, at = p
    rows = _rows(fp)
    try:
        if 'contract_type' in q:
            rows = [o for o in rows if o.get('contract_type') == q['contract_type']]
        for fld, conv in (('expiration_date', str), ('strike_price', _num)):
            for op, f in (('', lambda a, b: a == b), ('.gte', lambda a, b: a >= b), ('.gt', lambda a, b: a > b),
                          ('.lte', lambda a, b: a <= b), ('.lt', lambda a, b: a < b)):
                if fld + op in q:
                    v = conv(q[fld + op])
                    rows = [o for o in rows if o.get(fld) is not None and f(o[fld], v)]
    except ValueError as e:
        return _ref(400, 'bad_query', str(e))
    rows.sort(key=lambda o: (o.get(sort) is None, o.get(sort), o.get('ticker')), reverse=order == 'desc')
    page = rows[cur:cur + limit]
    body = {'status': 'OK', 'request_id': f'replay-{r.run}', 'as_of': str(D), 'results': page}
    if mod: body['modelled'] = True
    if cur + limit < len(rows):
        nq = {k: v for k, v in q.items() if k != 'cursor'}; nq['cursor'] = cur + limit
        body['next_url'] = f'/_replay/v0{r.path}?' + urllib.parse.urlencode(nq)
    return 200, body, _hdr(('MODELLED vendor as_of re-pull' if mod else 'on-D capture') + f', pulled_at {at}')
