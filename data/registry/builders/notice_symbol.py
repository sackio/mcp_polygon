"""Which ticker(s) a delisting notice (Form 25 / 25-NSE) is about: match the SECURITY NAMED in the notice, never the cik alone.
resolve(securityClass, cands) -> (list of tickers, how). cands = {ticker: (name, vendor type, last snapshot)} for the notice's cik, from month-end
snapshots visible at the notice and no older than 120 days before filedDate. No security named, or no match -> [] (no symbol)."""
import re
FT = {'ETF', 'INDEX', 'ETN', 'ETV', 'ETS', 'FUND'}
CT = {'CS', 'ADRC'}
STOP = {'the','trust','etf','etfs','fund','funds','shares','share','of','inc','series','etn','etns','and','llc','due','class','index'}
AB = {'intl': 'international', 'u': 'us', 'emgs': 'emerging', 'mkts': 'markets', 'sm': 'small'}
COM = re.compile(r'common|ordinary|beneficial interest|american deposit\w*\b(?!\s+(?:warrant|right|note))|class [a-c]\b(?!(?:(?!\b(?:shares?|stock|and|or)\b)[^;,(])*\b(?:warrant|right|note|preferred|preference))|capital stock', re.I)
COM_WIDE = re.compile(r'common|ordinary|beneficial interest|american deposit|class [a-c]\b|capital stock', re.I)
PREF = re.compile(r'\bpref|\bpfd', re.I)
NON = re.compile(r'preferred|preference|\bnotes?\b|warrant|\brights?\b|\bunits?\b|bond|debenture|\bdue\b|%', re.I)
# one numbered or fixed-rate preferred issue held through depositary shares ('ADS representing 8.75% Series G Preferred') is not the common or ADS line
ADSPREF = re.compile(r'american deposit[^;]*?(?:%[^;]*\bprefer|\bprefer[^;]*\bseries\s+[a-z]\b|%[^;]*\bseries\s+[a-z]\b)', re.I)
DEBT = re.compile(r'\bnotes?\b|\bguarant|debenture|\bdue\b|trust preferred', re.I)
BUYS = re.compile(r'^\W*(?:\w+\s+){0,3}(?:warrants?|rights?)\b[^;]*\b(?:purchase|entitl|exercis)', re.I)
PURCH = re.compile(r'(common|ordinary)[^;,]{0,20}purchase\s+(right|warrant)', re.I)

def tok(s):
    s = re.sub(r'\([^)]*\)', ' ', s.lower()).replace('u.s.', 'us').replace('&', ' ')
    return frozenset(AB.get(w, w) for w in re.findall(r'[a-z0-9]+', s)) - STOP

def segs(s):
    return [x for x in re.split(r';|\n|,(?!\s*inc)|\s&\s(?=\w+shares)|\sand\s(?=(?:the\s)?[A-Z]\w+)', s) if tok(x)]

def is_common(seg, strict=True):
    c, n = (COM if strict else COM_WIDE).search(seg), NON.search(seg)
    return bool(c) and not (strict and ADSPREF.search(seg)) and not PURCH.search(seg) and (not n or c.start() < n.start())

def resolve(cls, cands):
    if not cls or not cls.strip() or not cands: return [], 'no_security_named' if not (cls and cls.strip()) else 'no_candidates'
    out = {}
    for m in re.finditer(r'\(([^)]*)\)', cls):
        for p in re.findall(r'\b[A-Z][A-Z.]{0,5}\b(?!\s?/?\d\d)', m.group(1)):       # 'FDX 31', 'ERJ/22' are bond symbols
            if cands.get(p, ('', None))[1] in CT and BUYS.search(cls[:m.start()].split(';')[-1]): continue   # what a warrant buys
            if p in cands and p not in ('ETF', 'ETN', 'ADS', 'ADR'): out[p] = 'paren'
    names = {t: tok(nm or '') for t, (nm, ty, ls) in cands.items()}
    debt = bool(DEBT.search(cls)) and not COM.search(cls)      # only debt named: the issuer's name in it is not its stock
    for s in segs(cls):
        if any(p in re.findall(r'[A-Z.]+', ' '.join(re.findall(r'\(([^)]*)\)', s))) for p in out): continue
        k = tok(s); ex = [t for t, x in names.items() if x and x == k and not (debt and cands[t][1] not in FT)]
        if len(ex) == 1: out[ex[0]] = 'name'; continue
        if not ex and len(k) >= 2:
            sb = [t for t, x in names.items() if cands[t][1] in FT and k <= x]
            if len(sb) == 1: out[sb[0]] = 'name_subset'
    last = max((v[2] for v in cands.values()), default='')
    now = {t: v for t, v in cands.items() if v[2] == last}          # listed at the newest snapshot: a predecessor ticker is not
    for s in [x for x in re.split(r';', cls)]:
        strict = is_common(s)
        if strict or is_common(s, False):
            one = common_of(s, now)      # a preferred issue only when the ticker itself is that preferred (HSBCpA, AXIApC)
            if len(one) == 1 and (strict or (PREF.search(s) and PREF.search(cands[one[0]][0] or ''))): out.setdefault(one[0], 'only_common')
        u = s
        for rx, ty in ((r'\bunits?\b', 'UNIT'), (r'\bwarrants?\b', 'WARRANT'), (r'\brights?\b', 'RIGHT')):
            m = re.search(rx, u, re.I)
            # the class itself, not what a unit holds or a warrant buys: at the start, or after the last comma / 'and'
            if m and re.search(r'(^|,|\band)\s*(\w+\s){0,2}$', u[:m.start()], re.I) and not (ty != 'UNIT' and re.search(r'consisting|comprised|each', u[:m.start()], re.I)) \
                    and not (ty == 'RIGHT' and re.search(r'associated|attached|purchase', u, re.I)):
                one = [t for t, v in now.items() if v[1] == ty]
                if len(one) == 1: out.setdefault(one[0], 'only_' + ty.lower())
    return sorted(out), '+'.join(sorted(set(out.values()))) or 'no_match'


def plain(ts):
    """drop when-issued / unit / warrant / Nasdaq fifth-letter variants of another candidate (WWAVw, IAN.U, FLYRE, CACH.R)"""
    return [t for t in ts if not any(t != b and re.fullmatch(re.escape(b) + r'(w|\.?(U|WS|W|R|WI)|D|E)', t) for b in ts)]


NOTCS = re.compile(r'\bpfd|\bprf|preferred|\bprp|\bnotes?\b|\bwts?\b|warrant|\bunits?\b|\brights?\b|\bdep(osit\w*)?\s+sh|\bdp\b|mitts|\bsub n|%|\bcum\b|\bd\.s\.|\bex\b|\bsenior|\bsr\b', re.I)
CLS = re.compile(r'\b(?:cl|class|ser|series)[\s.-]*([a-k])\b', re.I)

def common_of(seg, now):
    """the common-stock ticker a segment means: vendor-typed common first, an untyped candidate only when none is typed; share class must agree"""
    def letter(t, nm):
        m = CLS.search(nm or '') or re.fullmatch(r'[A-Z]+\.([A-K])', t)
        return m.group(1).upper() if m else None
    pool = {t: v for t, v in now.items() if v[1] in CT or v[1] in ('FUND', 'ETV') or (v[1] is None and not NOTCS.search(v[0] or ''))}
    if len(plain(list(pool))) > 1:
        want = {x.upper() for x in CLS.findall(seg)}
        if len(want) > 1: return []
        w = next(iter(want), None)
        same = {t: v for t, v in pool.items() if letter(t, v[0]) == w}
        if w and not same and any(letter(t, v[0]) for t, v in pool.items()): return []
        pool = same or pool
    one = plain(list(pool))
    if len(one) > 1:
        typed = plain([t for t in pool if pool[t][1] in CT])
        one = typed if len(typed) == 1 else one
    return one
