#!/usr/bin/env python3
"""econ_numbers_benzinga_v1: macro releases with consensus, parsed from Benzinga's "econ #s" news channel
(quantum-navigator bc346a13 12-06; Ben #quantum-navigator 12-07 00:05Z; plan:P20).
Headlines such as "Nonfarm Payrolls For Nov. -6,000 Vs 92K Estimate" or "U.S. Unemployment Rate For Nov 4.0% Vs 4.1% Est.;
Prior 4.1%" are parsed into metric, period, actual, estimate, prior, country; the raw title is kept and unparsed rows stay
(parsed=False) so nothing is silently dropped.
Two sources, one column `avail_at` for the gate:
  history  REST /benzinga/v2/news channels="econ #s", 2011-02 onward, published before the first-seen capture began.
           avail_at = published_at (vendor clock; can be backdated; floor pending quantum-reviewer).
  forward  rows of benzinga_news_headlines_firstseen_v1 (1-min poll, 5-min until 2026-12-26, non-seed) whose channels contain "econ #s".
           avail_at = that capture's landed_at (measured first sight).
Modes:  --backfill  fetch history into history.parquet (one-off; resumable by month)
        --if-new    the same, skipped when no news poll wrote rows since the last build (_landed.tsv: one line per build that added rows)
        (default)   rebuild econ_numbers_benzinga_v1.parquet from history.parquet + first-seen files (atomic replace).
Rows are keyed by article_id and are never removed. The parse is frozen for this dataset name: a parser change ships as
econ_numbers_benzinga_v2, never as an in-place restatement of v1. Added columns (series, surprise; SERIES_V) leave existing
columns byte-identical.
Gate (quantum-reviewer@8e9bb53): history rows are MODELLED; matched to a scheduled US release -> max(published_at, release + 21 s);
unmatched -> 23:59 ET of the published date (3% of matched rows had published_at < schedule, so +60 s was not allowed);
then max(that, last_updated) (quantum-reviewer@0190e6d), since a corrected headline keeps its published_at.
Last line starts 'econ_numbers'."""
import os, re, sys, glob, time, requests, pandas as pd

PARSER = 1
SERIES_V = 1   # series/surprise columns (navigator cec8202c); additive, existing columns unchanged
UNMATCHED, UNMATCHED_S = 'eod', 60   # reviewer: +60 s only if matched rows show ~0 published_at < scheduled release; else 'eod'
REPO = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', '..')
D = os.path.join(REPO, 'data', 'refdata', 'econ_numbers_benzinga_v1')
FS = os.path.join(REPO, 'data', 'refdata', 'benzinga_news_headlines_firstseen_v1')
CH = 'econ #s'

NUM = r'[-+]?\$?\d[\d,]*(?:\.\d+)?\s?(?:%|K|M|B|T|bps|bp)?(?![A-Za-z])'
LAB_E = r'(?:Est(?:imate|imates)?|Expected|Exp|Forecast|Consensus)\.?'
LAB_P = r'(?:Prior|Previous|Prev|Last)\.?'
COUNTRIES = ['U.S.', 'US', 'USA', 'United States', 'UK', 'U.K.', 'Euro Zone', 'Eurozone', 'Euro Area', 'Germany', 'German', 'France',
             'French', 'Italy', 'Italian', 'Spain', 'Spanish', 'Japan', 'Japanese', 'China', 'Chinese', 'Canada', 'Canadian', 'Australia',
             'Australian', 'New Zealand', 'Switzerland', 'Swiss', 'Sweden', 'Swedish', 'Norway', 'Norwegian', 'India', 'Indian', 'Brazil',
             'Mexico', 'South Korea', 'Korea', 'Turkey', 'Russia', 'South Africa', 'Hong Kong', 'Singapore', 'Taiwan', 'Ireland',
             'Netherlands', 'Poland', 'Indonesia', 'Philippines', 'Thailand', 'Malaysia', 'Chile', 'Colombia', 'Peru', 'Israel']
CMAP = {'U.S.': 'US', 'USA': 'US', 'United States': 'US', 'U.K.': 'UK', 'Eurozone': 'Euro Zone', 'Euro Area': 'Euro Zone',
        'German': 'Germany', 'French': 'France', 'Italian': 'Italy', 'Spanish': 'Spain', 'Japanese': 'Japan', 'Chinese': 'China',
        'Canadian': 'Canada', 'Australian': 'Australia', 'Swiss': 'Switzerland', 'Swedish': 'Sweden', 'Norwegian': 'Norway',
        'Indian': 'India', 'Korea': 'South Korea'}
COUNTRIES += ['Euro-Zone', 'EZ', 'ECB', 'Bank of Japan', 'BoJ', 'BOJ', 'Tankan', 'Bank of England', 'BoE', 'BOE', 'RBA', 'RBNZ', 'Bank of Canada',
              'BoC', 'BOC', 'SNB', 'ZEW', 'Ifo', 'IFO', 'GfK', 'GFK', 'Caixin', 'BRC', 'Nationwide', 'Halifax', 'Rightmove', 'CBI', 'Riksbank', 'Norges', 'EU',
              'GBR', 'EUR', 'JPN', 'CAN', 'AUS', 'CHN', 'DEU', 'FRA', 'ITA', 'ESP', 'NZL', 'CHE', 'SWE', 'NOR', 'IND', 'BRA', 'MEX', 'KOR', 'ZAF']
CMAP.update({'Euro-Zone': 'Euro Zone', 'EZ': 'Euro Zone', 'ECB': 'Euro Zone', 'Bank of Japan': 'Japan', 'BoJ': 'Japan', 'BOJ': 'Japan', 'Tankan': 'Japan',
             'Bank of England': 'UK', 'BoE': 'UK', 'BOE': 'UK', 'RBA': 'Australia', 'RBNZ': 'New Zealand', 'Bank of Canada': 'Canada', 'BoC': 'Canada',
             'BOC': 'Canada', 'SNB': 'Switzerland', 'ZEW': 'Germany', 'Ifo': 'Germany', 'IFO': 'Germany', 'GfK': 'Germany', 'GFK': 'Germany',
             'Caixin': 'China', 'BRC': 'UK', 'Nationwide': 'UK', 'Halifax': 'UK', 'Rightmove': 'UK', 'CBI': 'UK', 'Riksbank': 'Sweden', 'Norges': 'Norway', 'EU': 'Euro Zone', 'GBR': 'UK', 'EUR': 'Euro Zone', 'JPN': 'Japan', 'CAN': 'Canada',
             'AUS': 'Australia', 'CHN': 'China', 'DEU': 'Germany', 'FRA': 'France', 'ITA': 'Italy', 'ESP': 'Spain', 'NZL': 'New Zealand',
             'CHE': 'Switzerland', 'SWE': 'Sweden', 'NOR': 'Norway', 'IND': 'India', 'BRA': 'Brazil', 'MEX': 'Mexico', 'KOR': 'South Korea', 'ZAF': 'South Africa'})
CRE = re.compile(r'^(' + '|'.join(re.escape(c) for c in sorted(COUNTRIES, key=len, reverse=True)) + r')(?=\s|$)\s*')
CANY = re.compile(r"(?<![A-Za-z])(" + '|'.join(re.escape(c) for c in sorted(COUNTRIES, key=len, reverse=True)) + r")(?:'s)?(?![A-Za-z])")
TAG = re.compile(r'^(?:(From Earlier|Reported Earlier|Earlier|CORRECTION|CORRECTED|UPDATE|UPDATED|EXCLUSIVE|BREAKING)\s*[:,\-]\s*)+', re.I)
RUMOR = re.compile(r'hearing|chatter|rumou?r|sources say|said to', re.I)
MULT = {'K': 1e3, 'M': 1e6, 'B': 1e9, 'T': 1e12}

# Scheduled release time ET per US release (regex on metric, case-insensitive), first match wins. Source: each agency's
# published release schedule (BLS, BEA, Census, DOL, Fed Board, ISM, UMich/SCA, Conference Board, NAR, EIA, ADP, S&P Global,
# MNI/ISM-Chicago, Baker Hughes). quantum-reviewer@8e9bb53: matched rows gate at max(published_at, release + 21 s).
SCHED = [
    (r'baker hughes|rig count', '13:00', 'Baker Hughes rig count (Fri 13:00 ET)'),
    (r'\bADP\b', '08:15', 'ADP National Employment Report'),
    (r'bloomberg', '09:45', 'Bloomberg Consumer Comfort (Thu 09:45 ET)'),
    (r'ISM.?N(?:ew )?Y(?:ork)?|NY business conditions', '09:45', 'ISM-New York Business Conditions'),
    (r'natural gas storage|natgas storage', '10:30', 'EIA Weekly Natural Gas Storage Report'),
    (r'crude|gasoline (?:inventor|stock)|distillate|cushing|refinery|EIA', '10:30', 'EIA Weekly Petroleum Status Report'),
    (r'FOMC|fed(?:eral)? funds|interest rate decision|fed interest', '14:00', 'Federal Reserve FOMC statement'),
    (r'consumer credit', '15:00', 'Fed G.19 Consumer Credit'),
    (r'industrial production|capacity utili[sz]ation|manufacturing (?:production|output)', '09:15', 'Fed G.17 Industrial Production'),
    (r'chicago pmi|chicago purchasing|ism.chicago', '09:45', 'ISM-Chicago Business Barometer'),
    (r'(?:s&p global|markit).*pmi|pmi.*(?:s&p global|markit)|flash .*pmi', '09:45', 'S&P Global US PMI'),
    (r'\bISM\b|michigan|umich|consumer sentiment|consumer expectations|inflation expectations|new home sales|JOLTS|job openings|construction spending|pending home|existing home|factory orders|business inventor|wholesale (?:inventor|sales)|consumer confidence|conference board|leading (?:economic )?indicators|leading index|richmond', '10:00', 'ISM / UMich SCA / Census / BLS JOLTS / NAR / Conference Board 10:00 ET releases'),
    (r'nonfarm|non-farm|payroll|unemployment rate|\bU-?6\b|participation rate|hourly earnings|weekly hours|jobless|continuing claims|initial claims|\bCPI\b|consumer price|\bPPI\b|producer price|retail sales|durable goods|\bGDP\b|\bPCE\b|personal (?:income|spending|consumption)|core price|trade balance|goods trade|housing starts|building permits|import price|export price|empire state|ny fed|philadelphia fed|philly fed|productivity|unit labor|employment cost|current account|national activity|advance (?:goods|retail)|real earnings', '08:30', 'BLS / BEA / Census / DOL / NY Fed / Philadelphia Fed 08:30 ET releases'),
]
SCHED_RE = [(re.compile(r, re.I), t, src) for r, t, src in SCHED]
ET = 'America/New_York'


def sched(metric):
    if not metric: return None, None
    for r, t, src in SCHED_RE:
        if r.search(metric): return t, src
    return None, None


# series (quantum-navigator cec8202c): country-qualified, name variants collapsed, e.g. US.CPI_MOM, US.NFP, US.GDP_QOQ.
# Country: ISO-style code from `country`; a headline naming no country is US (Benzinga's convention for US releases).
CC = {'US': 'US', None: 'US', 'UK': 'GB', 'Germany': 'DE', 'Japan': 'JP', 'Euro Zone': 'EZ', 'China': 'CN', 'Australia': 'AU',
      'France': 'FR', 'Canada': 'CA', 'India': 'IN', 'Italy': 'IT', 'Spain': 'ES', 'Switzerland': 'CH', 'South Korea': 'KR',
      'Brazil': 'BR', 'New Zealand': 'NZ', 'Hong Kong': 'HK', 'Mexico': 'MX', 'South Africa': 'ZA', 'Sweden': 'SE', 'Norway': 'NO',
      'Russia': 'RU', 'Turkey': 'TR', 'Singapore': 'SG', 'Taiwan': 'TW', 'Ireland': 'IE', 'Netherlands': 'NL', 'Poland': 'PL',
      'Indonesia': 'ID', 'Philippines': 'PH', 'Thailand': 'TH', 'Malaysia': 'MY', 'Chile': 'CL', 'Colombia': 'CO', 'Peru': 'PE',
      'Israel': 'IL', 'non-US (reported earlier)': 'XX'}
MONTHS = r'(?:jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[a-z]*\.?'
QUAL = [(r'\b(?:mom|m/m|month[- ]over[- ]month|monthly)\b', 'MOM'), (r'\b(?:yoy|y/y|year[- ]over[- ]year|annual(?! ?ized)|year)\b', 'YOY'),
        (r'\b(?:qoq|q/q|quarter[- ]over[- ]quarter|annuali[sz]ed|saar)\b', 'QOQ'), (r'\b(?:wow|w/w|week[- ]over[- ]week|weekly)\b', 'WOW')]
ALIAS = [(r'^core (?:cpi|consumer price(?:s| index)?)', 'CORE_CPI'), (r'^(?:cpi|consumer price(?:s| index)?)$', 'CPI'),
         (r'^core (?:ppi|producer price(?:s| index)?)', 'CORE_PPI'), (r'^(?:ppi|producer price(?:s| index)?)(?: final demand)?$', 'PPI'),
         (r'^core pce(?: price index| prices)?$|^core personal consumption expenditures?(?: price index)?$', 'CORE_PCE'),
         (r'^pce(?: price index| prices)?$|^personal consumption expenditures? price index$', 'PCE'),
         (r'^(?:adp )(?:national )?(?:non-?farm )?(?:employment change|payrolls?|employment)', 'ADP'),
         (r'^private (?:non-?farm )?payrolls?$', 'PRIVATE_NFP'), (r'^non-?farm (?:employment change|payrolls?)$', 'NFP'),
         (r'^u-?6(?: unemployment rate)?$', 'U6'), (r'^unemployment rate$', 'UNEMPLOYMENT'),
         (r'^(?:initial )?jobless claims$|^initial claims$', 'INITIAL_CLAIMS'), (r'^continuing (?:jobless )?claims$', 'CONTINUING_CLAIMS'),
         (r'^gdp$|^gross domestic product$', 'GDP'), (r'^gdp price (?:index|deflator)$', 'GDP_PRICE_INDEX'),
         (r'^core retail sales$|^retail sales ex[- ]?autos?$|^retail sales less autos$', 'CORE_RETAIL_SALES'),
         (r'^retail sales control group$|^retail control$', 'RETAIL_CONTROL'), (r'^(?:advance )?retail sales$', 'RETAIL_SALES'),
         (r'^average hourly earnings$', 'AHE'), (r'^average weekly hours$', 'AVG_WEEKLY_HOURS'),
         (r'^(?:labor force )?participation rate$', 'PARTICIPATION'),
         (r'^ism (?:manufacturing )?(?:pmi|index)$|^ism manufacturing$', 'ISM_MANUFACTURING'),
         (r'^ism (?:non-?manufacturing|services)(?: pmi| index| composite)?$', 'ISM_SERVICES'),
         (r'^(?:university of |univ\.? of |u of |u\.? ?of ?m |u\.? ?)?mich(?:igan)? (?:consumer )?(?:sentiment|confidence)(?: index)?$', 'UMICH_SENTIMENT'),
         (r'^jolts?(?: job openings)?$|^job openings$', 'JOLTS'), (r'^core durable goods(?: orders)?$|^durable goods(?: orders)? ex[- ]?transport(?:ation)?$', 'CORE_DURABLE_GOODS'),
         (r'^durable goods(?: orders)?$', 'DURABLE_GOODS'), (r'^(?:eia |doe )?crude (?:oil )?inventor(?:y|ies)(?: change)?$', 'EIA_CRUDE_INVENTORIES'),
         (r'^(?:eia |doe )?gasoline inventor(?:y|ies)(?: change)?$', 'EIA_GASOLINE_INVENTORIES'),
         (r'^(?:eia |doe )?distillate inventor(?:y|ies)(?: change)?$', 'EIA_DISTILLATE_INVENTORIES'),
         (r'^(?:eia )?natural gas (?:storage|inventor(?:y|ies))(?: change)?$|^natgas storage$', 'EIA_NATGAS_STORAGE'),
         (r'^housing starts$', 'HOUSING_STARTS'), (r'^building permits$', 'BUILDING_PERMITS'), (r'^new home sales$', 'NEW_HOME_SALES'),
         (r'^existing home sales$', 'EXISTING_HOME_SALES'), (r'^pending home sales$', 'PENDING_HOME_SALES'),
         (r'^industrial production$', 'INDUSTRIAL_PRODUCTION'), (r'^capacity utili[sz]ation(?: rate)?$', 'CAPACITY_UTILIZATION'),
         (r'^(?:fomc |fed |federal reserve )?(?:interest )?rate decision$|^fed funds rate$|^interest rate decision$', 'RATE_DECISION'),
         (r'^(?:conference board )?consumer confidence(?: index)?$', 'CONSUMER_CONFIDENCE'),
         (r'^(?:philadelphia|philly) fed(?: manufacturing)?(?: index| survey)?$', 'PHILLY_FED'),
         (r'^(?:ny |new york )?empire state(?: manufacturing)?(?: index| survey)?$', 'EMPIRE_STATE'),
         (r'^trade balance$', 'TRADE_BALANCE'), (r'^factory orders$', 'FACTORY_ORDERS'), (r'^chicago pmi$', 'CHICAGO_PMI'),
         (r'^(?:markit|s&p global) (?:us )?manufacturing pmi$|^manufacturing pmi$', 'MANUFACTURING_PMI'),
         (r'^(?:markit|s&p global) (?:us )?services pmi$|^services pmi$', 'SERVICES_PMI'),
         (r'^(?:markit|s&p global) (?:us )?composite pmi$|^composite pmi$', 'COMPOSITE_PMI')]
ALIAS_RE = [(re.compile(r), c) for r, c in ALIAS]

# series_id (thread-quantum-navigator-1 09972653, 12-23): one id per release for names that `series` splits. `series` stays as served (immutable);
# every other series maps to itself. Joined only where the headline is the same statistic: NFIB optimism, Conference Board confidence, durable
# goods (always a monthly % change; the early headlines leave the MoM out), GDP growth, ISM composites, China's official manufacturing PMI
# (Caixin and RatingDog are a different survey: kept apart, joined with each other, since RatingDog took it over in 2025).
SERIES_ID = {'US.NFIB_OPTIMISM': ['US.NFIB_SMALL_BUSINESS_OPTIMISM', 'US.NFIB_SMALL_BUSINESS_INDEX', 'US.NFIB_SMALL_BUSINESS_OPTIMISIM'],
    'US.CONSUMER_CONFIDENCE': ['US.CB_CONSUMER_CONFIDENCE', 'US.CB_CONSUMER_CONFIDENCE_FOR'],
    'US.UMICH_SENTIMENT': ['US.UM_CONSUMER_CONFIDENCE', 'US.U_OF_M_CONSUMER_CONFIDENCE'],
    'US.CORE_DURABLE_GOODS_MOM': ['US.CORE_DURABLE_GOODS', 'US.CORE_DURABLES_GOODS_ORDERS_MOM', 'US.DURABLES_EX_TRANSPORTATION', 'US.DURABLES_EX_TRANSPORT',
        'US.DURABLES_EX_TRANSPORT_MOM', 'US.DURABLES_EXCLUDING_TRANSPORT_MOM', 'US.DURABLE_GOOD_ORDERS_EX_TRANSPORTATION', 'US.NEW_DURABLE_GOODS_ORDERS_EX_TRANSPORTATION_MOM'],
    'US.DURABLE_GOODS_MOM': ['US.DURABLE_GOODS', 'US.DURABLE_GOOD_ORDERS', 'US.DURABLE_ORDERS', 'US.DURABLE_GOODS_ORDER_MOM', 'US.NEW_DURABLE_GOODS_ORDERS_MOM'],
    'US.GDP_QOQ': ['US.REAL_GDP_QOQ', 'US.REAL_GDP_QQ_QOQ', 'US.GDP_COMES', 'US.GDP_SECOND_ESTIMATE', 'US.CORRECT_GDP'],
    'US.ISM_MANUFACTURING': ['US.ISM', 'US.ISM_COMES'],
    'US.ISM_SERVICES': ['US.ISM_NON_MANF_COMPOSITE', 'US.ISM_NON_MANU_COMPOSITE', 'US.ISM_NON_MANUFACTURING_COMPOSITE_INDEX'],
    'CN.MANUFACTURING_PMI': ['CN.MANUFACTURING_PURCHASING_MANAGERS_INDEX', 'CN.MANUFACTURING_PURCHASING_MANAGERS_INDEX_PMI', 'CN.OFFICIAL_MANUFACTURING_PMI',
        'CN.CHINESE_MANUFACTURING_PMI', 'CN.FROM_OVER_THE_WEEKEND_CHINA_MANUFACTURING_PMI'],
    'CN.CAIXIN_MANUFACTURING_PMI': ['CN.CAIXIN_MANUFACTURING_PURCHASING_MANAGERS_INDEX', 'CN.CAIXIN_MANUFACTURING_PURCHASING_MANAGERS_INDEX_PMI',
        'CN.CAIXIN_MANUFACTURING_PURCHASING_MANAGERS_INDEX_MOM', 'CN.RATINGDOG_MANUFACTURING_PURCHASING_MANAGERS_INDEX',
        'CN.RATINGDOG_MANUFACTURING_PURCHASING_MANAGERS_INDEX_MOM', 'CN.CHINA_RATINGDOG_MANUFACTURING_PURCHASING_MANAGERS_INDEX']}
_SID = {v: k for k, vs in SERIES_ID.items() for v in vs}
assert sum(map(len, SERIES_ID.values())) == len(_SID) and not set(_SID) & set(SERIES_ID)


def series_of(metric, country):
    if not metric: return None
    m = metric.lower().replace('&amp;', '&')
    m = re.sub(r"^(?:update|updated|correction|corrected|from earlier|reported earlier)\s*[:,\-]\s*", '', m)
    m = CANY.sub(' ', m) if country not in (None, 'US') else re.sub(r"(?<![a-z])(?:u\.s\.|usa|us)(?:'s)?(?![a-z])", ' ', m)
    q = None
    for rx, tag in QUAL:
        if re.search(rx, m):
            q = q or tag; m = re.sub(rx, ' ', m)
    m = re.sub(r'\((?:q[1-4]|' + MONTHS + r'|\d{4}|prelim(?:inary)?|final|flash|advance|2nd est\.?|3rd est\.?|second estimate|third estimate|sa|nsa|s\.a\.?|n\.s\.a\.?)?\)', ' ', m)
    m = re.sub(r'\b(?:prelim(?:inary)?|final|flash|advance|preliminary reading|reading|revised|q[1-4]|' + MONTHS + r'|\d{4})\b', ' ', m)
    m = re.sub(r'[()]', ' ', m); m = re.sub(r'\s+', ' ', m).strip(' .,:;-')
    base = next((c for r, c in ALIAS_RE if r.search(m)), None)
    if base is None:
        base = re.sub(r'_+', '_', re.sub(r'[^A-Z0-9]', '_', m.upper().replace('&', ' AND '))).strip('_') or None
        if base is None: return None
    if base == 'GDP' and q is None: q = 'QOQ'
    return f"{CC.get(country, 'XX')}.{base}{'_' + q if q else ''}"


def num(s):
    if s is None: return None, None
    s = s.strip(); u = None
    m = re.match(r'([-+]?)\$?([\d,]*\.?\d+)\s?(%|K|M|B|T|bps|bp)?$', s)
    if not m: return None, None
    v = float(m.group(2).replace(',', '')) * (-1 if m.group(1) == '-' else 1)
    u = m.group(3)
    if u in MULT: v *= MULT[u]
    return v, ('%' if u == '%' else 'bps' if u in ('bps', 'bp') else None)


def parse(title):
    t = re.sub(r'\s+', ' ', (title or '').replace('&#39;', "'").replace('&amp;', '&')).strip()
    o = dict(metric=None, period=None, actual=None, estimate=None, prior=None, units=None, country=None, revision=False, parsed=False,
             tag=None, rumor=bool(RUMOR.search(t)))
    g = TAG.match(t)
    if g: o['tag'] = g.group(0).strip(' :,-').upper()
    t0, t = t, TAG.sub('', t)
    m = re.search(r'Revises? Prior (?:From )?(' + NUM + r') To (' + NUM + r')', t, re.I)
    if m:
        head = t[:m.start()].strip(); o['revision'] = True
        o['prior'], o['units'] = num(m.group(2))
    else:
        m = re.search(r'\s(' + NUM + r')\s*,?\s*(?:Vs\.?|versus|v\.)\s*(?:(' + LAB_E + r'|' + LAB_P + r')\s*)?(' + NUM + r')\s*(' + LAB_E + r'|' + LAB_P + r')?(.*)$', t, re.I)
        if not m: return t0, o
        head = t[:m.start()].strip()
        a, u = num(m.group(1)); o['actual'], o['units'] = a, u
        lab = (m.group(2) or m.group(4) or 'Est').lower()
        v2, _ = num(m.group(3))
        o['prior' if re.match(LAB_P, lab, re.I) else 'estimate'] = v2
        rest = m.group(5) or ''
        for pat, k in ((r'(' + NUM + r')\s*' + LAB_P, 'prior'), (LAB_P + r'\s*(?:Was\s*)?(' + NUM + r')', 'prior'),
                       (r'(' + NUM + r')\s*' + LAB_E, 'estimate'), (LAB_E + r'\s*(' + NUM + r')', 'estimate')):
            r = re.search(pat, rest, re.I)
            if r and o[k] is None: o[k] = num(r.group(1))[0]
    c = CRE.match(head)
    if c:
        o['country'] = CMAP.get(c.group(1), c.group(1)); head = head[c.end():]
    else:
        c = CANY.search(head)
        if c: o['country'] = CMAP.get(c.group(1), c.group(1))
    p = re.search(r'\s(?:For|In)\s+(?:The\s+)?(.+)$', head, re.I)
    if p and len(p.group(1)) <= 30:
        o['period'] = p.group(1).strip(' .,:'); head = head[:p.start()]
    o['metric'] = head.strip(' .,:-') or None
    o['parsed'] = o['metric'] is not None and (o['actual'] is not None or o['revision']) and not o['rumor']
    if o['tag'] and 'EARLIER' in o['tag'] and o['country'] is None: o['country'] = 'non-US (reported earlier)'
    return t0, o


def key():
    return [l.split('=', 1)[1].strip() for l in open(os.path.join(REPO, '.env')) if l.startswith(('MASSIVE_API_KEY=', 'POLYGON_API_KEY='))][0]


def backfill(start='2011-02'):
    s = requests.Session(); s.headers['Authorization'] = 'Bearer ' + key()
    H = os.path.join(D, 'history'); os.makedirs(H, exist_ok=True)
    end = pd.Timestamp.now(tz='UTC').strftime('%Y-%m')
    for mo in pd.period_range(start, end, freq='M'):
        f = os.path.join(H, f'{mo}.parquet')
        if os.path.exists(f) and str(mo) != end: continue
        url = 'https://api.massive.com/benzinga/v2/news'
        p = {'channels': CH, 'published.gte': f'{mo.start_time:%Y-%m-%d}', 'published.lt': f'{(mo + 1).start_time:%Y-%m-%d}', 'limit': 5000, 'sort': 'published.asc'}
        rows = []
        for _ in range(200):
            for i in range(6):
                r = s.get(url, params=p, timeout=90)
                if r.status_code != 429: break
                time.sleep(5 * (i + 1))
            r.raise_for_status(); j = r.json()
            for a in j.get('results') or []:
                rows.append((str(a['benzinga_id']), a.get('published'), a.get('last_updated'), a.get('title'),
                             '|'.join(a.get('channels') or []), ','.join(a.get('tickers') or [])))
            url, p = j.get('next_url'), None
            if not url: break
        d = pd.DataFrame(rows, columns=['article_id', 'published_at', 'last_updated', 'title', 'channels', 'tickers'])
        d['published_at'] = pd.to_datetime(d.published_at, utc=True)
        d['last_updated'] = pd.to_datetime(d.last_updated, utc=True, errors='coerce')
        d['fetched_at'] = pd.Timestamp.now(tz='UTC').floor('s')
        d.drop_duplicates('article_id').to_parquet(f + '.part', index=False); os.replace(f + '.part', f)
        print(mo, len(d), flush=True)


def build():
    fs = []
    for f in sorted(glob.glob(os.path.join(FS, '[0-9]' * 4 + '-*.parquet'))):
        x = pd.read_parquet(f, columns=['article_id', 'published_at', 'last_updated', 'title', 'channels', 'tickers', 'captured_at', 'landed_at', 'seed'])
        x = x[(~x.seed) & x.channels.map(lambda c: CH in list(c))]
        if len(x): fs.append(x)
    fsr = pd.concat(fs, ignore_index=True) if fs else pd.DataFrame(columns=['article_id', 'published_at', 'last_updated', 'title', 'channels', 'tickers', 'captured_at', 'landed_at'])
    t0 = pd.concat([pd.read_parquet(f, columns=['captured_at', 'seed']) for f in sorted(glob.glob(os.path.join(FS, '[0-9]' * 4 + '-*.parquet')))]).query('~seed').captured_at.min() if os.path.isdir(FS) else None
    hs = [pd.read_parquet(f) for f in sorted(glob.glob(os.path.join(D, 'history', '*.parquet')))]
    h = pd.concat(hs, ignore_index=True) if hs else pd.DataFrame(columns=['article_id', 'published_at', 'last_updated', 'title', 'channels', 'tickers', 'fetched_at'])
    if t0 is not None and not pd.isna(t0): h = h[h.published_at < t0]   # from the first non-seed poll on, only first-seen rows count
    h = h[~h.article_id.isin(set(fsr.article_id))]
    h = h.assign(source='history', captured_at=h.fetched_at, avail_at=h.published_at).drop(columns=['fetched_at'])
    fsr = fsr.assign(source='firstseen', avail_at=fsr.landed_at, channels=fsr.channels.map(lambda c: '|'.join(c)),
                     tickers=fsr.tickers.map(lambda c: ','.join(c))).drop(columns=['landed_at', 'seed'], errors='ignore')
    z = pd.concat([x for x in (h, fsr) if len(x)], ignore_index=True).drop_duplicates('article_id').sort_values(['avail_at', 'article_id'], kind='stable')
    P = z.title.map(parse)
    z['title'] = [p[0] for p in P]
    z = pd.concat([z.reset_index(drop=True), pd.DataFrame([p[1] for p in P])], axis=1)
    us = z.country.isna() | (z.country == 'US')
    S2 = [sched(m) if u else (None, None) for m, u in zip(z.metric, us)]
    z['sched_time_et'] = [x[0] for x in S2]; z['sched_source'] = [x[1] for x in S2]
    pub = pd.to_datetime(z.published_at, utc=True)
    d_et = pub.dt.tz_convert(ET).dt.strftime('%Y-%m-%d')
    z['sched_release_utc'] = pd.to_datetime(d_et + ' ' + z.sched_time_et.fillna('00:00')).dt.tz_localize(ET, ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC').where(z.sched_time_et.notna())
    eod = pd.to_datetime(d_et + ' 23:59').dt.tz_localize(ET, ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC')
    m = z.sched_release_utc.notna()
    hist = z.source == 'history'
    g = pub + pd.Timedelta(seconds=UNMATCHED_S) if UNMATCHED == 'plus60' else eod
    g = g.where(~m, pd.concat([pub, z.sched_release_utc + pd.Timedelta(seconds=21)], axis=1).max(axis=1))
    z['gate_basis'] = (m.map({True: 'max(published_at, sched+21s)', False: 'published_at+60s' if UNMATCHED == 'plus60' else '23:59 ET published date'})).where(hist, 'firstseen landed_at')
    lu = pd.to_datetime(z.last_updated, utc=True)   # quantum-reviewer@0190e6d: a later-corrected headline must not show early
    g = pd.concat([g, lu], axis=1).max(axis=1)
    z['avail_at'] = g.where(hist, pd.to_datetime(z.avail_at, utc=True))
    z.loc[hist & lu.isna(), 'actual'] = None   # no last_updated: a correction cannot be bounded, so the value is withheld (0 rows 12-07)
    z['modelled'] = hist
    z['parser_version'] = PARSER
    z['series'] = [series_of(m, c) if ok else None for m, c, ok in zip(z.metric, z.country, z.parsed)]
    z['surprise'] = z.actual - z.estimate
    z['series_version'] = SERIES_V
    z['series_id'] = [_SID.get(x, x) if x else None for x in z.series]
    for c in ('published_at', 'last_updated', 'captured_at', 'avail_at', 'sched_release_utc'): z[c] = pd.to_datetime(z[c], utc=True).astype('datetime64[us, UTC]')
    os.makedirs(D, exist_ok=True)
    out = os.path.join(D, 'econ_numbers_benzinga_v1.parquet')
    z.to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
    return z


if __name__ == '__main__':
    if '--backfill' in sys.argv:
        backfill(*(a for a in sys.argv[1:] if a != '--backfill'))
    out = os.path.join(D, 'econ_numbers_benzinga_v1.parquet')
    if '--if-new' in sys.argv and os.path.exists(out):
        # after each 1-min news poll (jobs.tsv benzinga_headlines_firstseen): build only when the poll wrote rows, and every 30 min anyway
        made = os.path.getmtime(out); news = max((os.path.getmtime(f) for f in glob.glob(os.path.join(FS, '[0-9]' * 4 + '-*.parquet'))), default=0)
        if news < made and time.time() - made < 1800: sys.exit(0)
    had = set(pd.read_parquet(out, columns=['article_id']).article_id) if os.path.exists(out) else set()
    z = build()
    new = z[~z.article_id.isin(had)]
    if had and len(new):   # one line per build that added rows, written after the file is in place: a reader's trigger (navigator 4e568d55)
        L = os.path.join(D, '_landed.tsv'); head = '' if os.path.exists(L) else 'written_at\tnew_rows\tparsed\tmin_published_at\tmax_avail_at\n'
        open(L, 'a').write(head + '\t'.join([pd.Timestamp.now(tz='UTC').isoformat(timespec='seconds'), str(len(new)), str(int(new.parsed.sum())),
                                             new.published_at.min().isoformat(), new.avail_at.max().isoformat()]) + '\n')
    print('econ_numbers rows', len(z), 'parsed', int(z.parsed.sum()), 'history', int((z.source == 'history').sum()),
          'firstseen', int((z.source == 'firstseen').sum()), 'max_avail', z.avail_at.max())
    sys.stdout.flush(); os._exit(0)
