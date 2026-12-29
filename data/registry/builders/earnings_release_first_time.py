# Earliest public time per earnings release, per (ticker, report_date ET), 2022-01-03.. (thread-tradedesk-12, 2026-11-04:
# re-audit of studies timed on Benzinga published_at). Report days = ET date of an 8-K item 2.02 acceptance, or a Benzinga
# schedule date, that has at least one timestamp below. Columns:
#   acc_202_at       EDGAR acceptance of the 8-K 2.02 (sec_filing_events_v2; ticker = filing's own, else PIT cik_ticker_map)
#   bz_first_at      first Benzinga headline that day for the ticker titled like a result print (EARN and not NOT below)
#                    whose title names the ticker or its issuer (names_issuer below)
#   wire_first_at    first GlobeNewswire/PR Newswire/Business Wire item that day, tickers-tagged, earnings-titled (mind
#                    news_articles; these feeds exist only from 2026-09-28 PRN / 10-06 GNW / 11-02 BW). wire_first_seen_at =
#                    mind's ingested_at for that item.
#   earliest_at      min(acc_202_at, bz_first_at, wire_first_at); earliest_src names which.
#   available_at     when a live reader can first have any of them: min(EDGAR release of the 8-K = _apis_util.edgar_release, bz_first_at,
#                    wire_first_seen_at). Until 12-23 it equaled earliest_at, so SEC rows were readable at acceptance (navigator 31a901a2).
# Same-ET-day matching: a release at 23:5x ET whose 8-K lands after midnight splits into two report days. Usage: no args.
import os, re, io, sys, subprocess, tempfile, pandas as pd, pyarrow.parquet as pq
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from _apis_util import edgar_release, check_release
D = ('/mnt/server6_nvme_c/massive-refdata' if __import__('os').path.isdir('/mnt/server6_nvme_c/massive-refdata') else '/mnt/nas/data/code/forks/mcp_polygon/data/refdata') + '/'   # live refdata = fast6c; NAS = hourly backup (quantum-data e0b22050)
OUT = D + 'earnings_release_first_time_v1.parquet'
T0 = pd.Timestamp('2022-01-03', tz='UTC')
NY = 'America/New_York'
# a RESULT print, not a notice about one: 'Earnings Scheduled For', 'to Report Q3 Results on', previews and call dates are
# the most common earnings-channel titles and precede the release by hours (measured 11-04: median 2.7 h ahead of the 8-K)
EARN = r'(?i)\bEPS\b[^.]*\$|\$-?\d[\d.,]*[^.]*\bEPS\b|\b(reports?|posts?|announces?|delivers?)\b.*\b(results|earnings|EPS)\b|\bQ[1-4]\b.*\b(results|revenue|sales)\b'
NOT = r'(?i)schedul|preview|\bto (post|report|release|announce|host|hold|present)\b|what.?s in store|expect|ahead of|\bwill (report|announce|release|host)\b|conference call|webcast|\bdate\b|\bon (mon|tue|wed|thu|fri)|estimate (for|ahead)|\bset to\b|options traders|\bbefore\b|\bwhisper'
def is_print(t): t = t.fillna(''); return t.str.contains(EARN) & ~t.str.contains(NOT)

# A Benzinga headline is tagged with every ticker it mentions, and market wraps / movers lists / peer results carry the
# ticker of a company they are not about ("Crude Oil Rises Sharply; Accenture Shares Fall After Q1 Results" tagged MU,
# 2h48m before Micron's release; quantum-data 8a3d8545). So a tagged ticker counts only if the title names it: the ticker
# itself, or its issuer's name from cik_ticker_map (first word, or first two when the first is generic or one letter, plus
# the two joined: "J.M. Smucker" -> "jm"). A ticker with no name in the map falls back to single-ticker articles only.
GENERIC = {'the', 'first', 'american', 'united', 'national', 'general', 'global', 'international', 'new', 'bank', 'great',
           'southern', 'northern', 'western', 'eastern', 'pacific', 'atlantic', 'central', 'community', 'citizens', 'peoples',
           'home', 'federal', 'capital', 'farmers', 'royal'}
SUFFIX = r'\b(inc|incorporated|corp|corporation|co|company|ltd|limited|plc|llc|lp|holdings?|group|common stock|class [a-z]|cl [a-z]|new|the|sa|nv|ag|se)\b'
def _norm(s): return ' ' + re.sub(r'[^a-z0-9]+', ' ', s.lower()).strip() + ' '
def _keys(n):
    t = re.sub(SUFFIX, ' ', _norm(n)).split()
    if not t: return set()
    k = {' '.join(t[:2]) if (t[0] in GENERIC or len(t[0]) <= 1) and len(t) > 1 else t[0]}
    if len(t) > 1: k.add(t[0] + t[1])
    return k
def issuer_keys():
    m = pd.read_parquet(D + 'cik_ticker_map.parquet', columns=['ticker', 'name']).dropna().drop_duplicates()
    out = {}
    for tk, n in zip(m.ticker, m.name): out.setdefault(tk, set()).update(_keys(n))
    return out
def names_issuer(title, tk, n_tags, keys):
    if re.search(r'[(:]\s*' + re.escape(tk) + r'\s*\)', title) or (len(tk) > 1 and re.search(r'(?<![A-Za-z0-9.])' + re.escape(tk) + r'(?![A-Za-z0-9])', title)):
        return True
    if tk not in keys: return n_tags == 1
    nt = _norm(title)
    return any(' ' + k + ' ' in nt for k in keys[tk])

def et_day(s): return s.dt.tz_convert(NY).dt.strftime('%Y-%m-%d')

def sec202(e=None):
    if e is None: e = pd.read_parquet(D + 'sec_filing_events_v2.parquet', columns=['form', 'items', 'acceptanceDateTime', 'filedDate', 'tickers', 'cik', 'accession'])
    e = e[e.form.str.startswith('8-K') & e['items'].fillna('').str.contains(r'\b2\.02\b') & e.acceptanceDateTime.notna()].copy()
    m = pd.read_parquet(D + 'cik_ticker_map.parquet', columns=['cik', 'ticker', 'type', 'first_snapshot', 'last_snapshot'])
    m['cik'] = pd.to_numeric(m.cik, errors='coerce'); m = m.dropna(subset=['cik', 'ticker'])
    m['a'] = pd.to_datetime(m.first_snapshot); m['b'] = pd.to_datetime(m.last_snapshot) + pd.Timedelta(days=31)
    m['cs'] = m.type.eq('CS'); m['span'] = m.b - m.a
    e['_i'] = range(len(e)); e['cik'] = pd.to_numeric(e.cik, errors='coerce')
    e['_d'] = e.acceptanceDateTime.dt.tz_convert(NY).dt.tz_localize(None)
    j = e.loc[e.cik.notna(), ['_i', 'cik', '_d']].merge(m, on='cik')
    j = j[(j._d >= j.a) & (j._d <= j.b)].sort_values(['_i', 'cs', 'span'], ascending=[True, False, False]).drop_duplicates('_i')
    own = e.tickers.fillna('').astype(str).str.replace(r"[\[\]\"' ]", '', regex=True).str.split(',').str[0]
    e['ticker'] = own.where(own.ne(''), e._i.map(j.set_index('_i').ticker)).fillna('')
    e = e[e.ticker.ne('')]
    e['report_date'] = et_day(e.acceptanceDateTime)
    e = e.sort_values('acceptanceDateTime').drop_duplicates(['ticker', 'report_date'])
    e['_rel'] = edgar_release(e.acceptanceDateTime, e.filedDate)
    return e[['ticker', 'report_date', 'acceptanceDateTime', 'accession', '_rel']].rename(columns={'acceptanceDateTime': 'acc_202_at', 'accession': 'acc_202_accession'})

def benzinga(since=T0, extra=None):
    b = pq.read_table(D + 'benzinga_news_headlines_v2.parquet', columns=['published_at', 'title', 'tickers', 'channels'],
                      filters=[('published_at', '>=', since)]).to_pandas()
    if extra is not None: b = pd.concat([b, extra], ignore_index=True)
    b = b[is_print(b.title)]
    b['_n'] = b.tickers.map(lambda x: 0 if x is None else len(x))
    b = b.explode('tickers').dropna(subset=['tickers']).rename(columns={'tickers': 'ticker'})
    keys = issuer_keys()
    b = b[[names_issuer(t, k, n, keys) for t, k, n in zip(b.title, b.ticker, b._n)]]
    b['report_date'] = et_day(b.published_at)
    # titles with one published_at: a fixed order, so the choice does not depend on the run: plain text before HTML-encoded, a result before guidance, fewest tags
    b['_h'] = b.title.str.contains('&#', regex=False); b['_g'] = b.title.str.contains('guidance', case=False, regex=False)
    b = b.sort_values(['published_at', '_h', '_g', '_n', 'title']).drop_duplicates(['ticker', 'report_date'])
    return b[['ticker', 'report_date', 'published_at', 'title']].rename(columns={'published_at': 'bz_first_at', 'title': 'bz_title'})

def wire():
    u = subprocess.run(['bash', '-c', '. /mnt/nas/data/code/mind/scripts/lib-mind-db.sh >/dev/null 2>&1; printf %s "$MIND_DB_DSN"'],
                       capture_output=True, text=True).stdout      # mind owns the DSN (primary moved to server7 2026-11-05)
    mm = re.match(r'postgres(?:ql)?://([^:]+):([^@]+)@([^:/]+):(\d+)/(\w+)', u)
    fd, ef = tempfile.mkstemp(dir='/tmp/claude-1000'); os.chmod(ef, 0o600)
    with os.fdopen(fd, 'w') as f:      # local mind-pgvector is only the psql client
        f.write(f'PGUSER={mm.group(1)}\nPGPASSWORD={mm.group(2)}\nPGHOST={mm.group(3)}\nPGPORT={mm.group(4)}\nPGDATABASE={mm.group(5)}\n')
    q = ("\\copy (select source, published_at, ingested_at, title, array_to_string(tickers, ',') tk from news_articles "
         "where source in ('globenewswire','prnewswire','businesswire') and cardinality(tickers) > 0) to stdout with csv header")
    try:
        r = subprocess.run(['docker', 'exec', '-i', '--env-file', ef, 'mind-pgvector', 'psql', '-X', '-v', 'ON_ERROR_STOP=1', '-c', q],
                           capture_output=True, text=True, timeout=900, check=True)
    finally:
        os.remove(ef)
    return wire_first(pd.read_csv(io.StringIO(r.stdout)))

def wire_first(w):
    """source, published_at, ingested_at, title, tk (comma-joined tickers) -> first earnings-titled item per ticker and ET day."""
    w = w[is_print(w.title)].copy()
    for c in ('published_at', 'ingested_at'): w[c] = pd.to_datetime(w[c], utc=True, format='ISO8601')
    w['ticker'] = w.tk.str.split(','); w = w.explode('ticker')
    w['report_date'] = et_day(w.published_at)
    w = w.sort_values(['published_at', 'ingested_at', 'source', 'title']).drop_duplicates(['ticker', 'report_date'])   # copies with one published_at: the one we received first (12-25: 4 rows moved between runs)
    return w[['ticker', 'report_date', 'published_at', 'ingested_at', 'source', 'title']].rename(columns={
        'published_at': 'wire_first_at', 'ingested_at': 'wire_first_seen_at', 'source': 'wire_source', 'title': 'wire_title'})

def keep_published(w, old, src='wire'):
    """w with the src (wire or bz) fields `old` (our last output) already published, where both hold the same item (one <src>_first_at). A copy found
    later must not move wire_first_seen_at, part of earnings_release_arrivals_v1's key, nor change a title: the store refuses changed old rows
    (12-28: CLVT, WAT; 12-29: bz_title of 9 releases)."""
    k = ['ticker', 'report_date', src + '_first_at']; c = [x for x in w.columns if x.startswith(src + '_') and x not in k]
    m = w[k].merge(old.loc[old[k[2]].notna(), k + c].assign(_hit=True), how='left', on=k); hit = m._hit.notna().values
    w = w.reset_index(drop=True).copy()
    for x in c: w[x] = m[x].where(hit, w[x])
    return w

def main():
    w, b = wire(), benzinga()
    if os.path.exists(OUT):
        old = pd.read_parquet(OUT); w, b = keep_published(w, old), keep_published(b, old, 'bz')
    save(join(sec202(), b, w), OUT)

def join(a, b, w, since='2022-01-03'):
    s = pd.read_parquet(D + 'benzinga_earnings_schedule.parquet', columns=['ticker', 'date', 'time', 'date_status'])
    s = s[(s.date >= since) & s.date_status.eq('confirmed')].drop_duplicates(['ticker', 'date'])
    s = s.rename(columns={'date': 'report_date', 'time': 'bz_sched_time_et'})[['ticker', 'report_date', 'bz_sched_time_et']]
    k = pd.concat([a[['ticker', 'report_date']], s[['ticker', 'report_date']]]).drop_duplicates()
    d = k.merge(a, how='left').merge(s, how='left').merge(b, how='left').merge(w, how='left')
    t = d[['acc_202_at', 'bz_first_at', 'wire_first_at']]
    d = d[t.notna().any(axis=1)].copy(); t = t.loc[d.index]
    d['earliest_at'] = t.min(axis=1)
    d['earliest_src'] = t.idxmin(axis=1).str.replace('_first_at', '').str.replace('_at', '')
    d['bz_lag_vs_earliest_s'] = (d.bz_first_at - d.earliest_at).dt.total_seconds()
    d['available_at'] = d[['_rel', 'bz_first_at', 'wire_first_seen_at']].min(axis=1)
    # rows only the SEC filing can have made readable: no headline or wire item at or before acceptance
    only = d.acc_202_at.notna() & ~(d.bz_first_at <= d.acc_202_at) & ~(d.wire_first_seen_at <= d.acc_202_at)
    check_release(d[only], 'available_at', 'acc_202_at', OUT); d = d.drop(columns='_rel')
    return d.sort_values(['report_date', 'ticker']).reset_index(drop=True)

def save(d, out):
    d.to_parquet(out + '.tmp', index=False); os.replace(out + '.tmp', out)
    print('rows', len(d), 'dates', d.report_date.min(), d.report_date.max(), 'src', d.earliest_src.value_counts().to_dict(),
          'has', {c: int(d[c].notna().sum()) for c in ('acc_202_at', 'bz_first_at', 'wire_first_at')},
          'bz_lag_s p50/p90 where both', d.bz_lag_vs_earliest_s[d.acc_202_at.notna() & d.bz_first_at.notna()].quantile([.5, .9]).round(0).tolist())

if __name__ == '__main__':
    main()
