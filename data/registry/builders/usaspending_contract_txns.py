"""USAspending prime CONTRACT transactions (FPDS) for listed companies, point-in-time.

usage: usaspending_contract_txns.py FY [FY ...] | all     (all = FY2008..current FY)
       usaspending_contract_txns.py --zip PATH            (process one local zip, test)
       usaspending_contract_txns.py combine

One row per transaction (base award or modification): federal_action_obligation is that
action's own delta, NOT the cumulative award amount, so summing rows with available_at <= t
is the obligation the market could see at t.

available_at (INFERRED, conservative):
  initial_report_date = when the action was first reported into FPDS (MEASURED field)
  DoD (awarding_agency_code 097): FPDS public release is delayed 90 days after action_date
  then +1 day, 12:00Z for USAspending's nightly FPDS load
  => available_at = max(initial_report_date, action_date + 90d if DoD) floored to day + 1d 12:00Z
Ticker: recipient_parent_name, else recipient_name, exact match on normalised name against
refdata/cik_ticker_map.parquet, restricted to the snapshot window covering action_date.
"""
import sys, os, re, io, zipfile, subprocess, datetime as dt
import pandas as pd

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'
R = ROOT + 'data/refdata/'
PARTS = ROOT + '.cache/usaspending_parts/'
TMP = '/tmp/claude-1000/usa/'
OUT = os.environ.get('USA_OUT') or R + 'usaspending_contract_txns_v1.parquet'
ARCH = 'https://files.usaspending.gov/award_data_archive/'
COLS = ['contract_transaction_unique_key', 'contract_award_unique_key', 'award_id_piid', 'modification_number',
        'parent_award_id_piid', 'federal_action_obligation', 'action_date', 'initial_report_date', 'last_modified_date',
        'awarding_agency_code', 'awarding_agency_name', 'awarding_sub_agency_name', 'recipient_uei', 'recipient_name',
        'recipient_parent_uei', 'recipient_parent_name', 'award_type', 'action_type', 'naics_code',
        'product_or_service_code', 'transaction_description']
SUF = {'INC', 'INCORPORATED', 'CORP', 'CORPORATION', 'CO', 'COMPANY', 'LLC', 'LTD', 'LIMITED', 'PLC', 'LP', 'THE',
       'HOLDINGS', 'HOLDING', 'NV', 'SA', 'AG', 'DE', 'DEL', 'NEW', 'COM', 'STK', 'CL', 'CLASS', 'A', 'COMMON',
       'STOCK', 'SHS', 'ORD'}


def norm(s):
    if not isinstance(s, str) or not s:
        return ''
    s = s.upper().replace('&', ' AND ').replace('INTL', 'INTERNATIONAL')
    s = re.sub(r'[^A-Z0-9 ]', ' ', s)
    w = s.split()
    while w and w[-1] in SUF:
        w.pop()
    while w and w[0] == 'THE':
        w.pop(0)
    return ' '.join(w)


def names():
    # every historical name a listed ticker carried (monthly snapshots), with its window
    m = pd.read_parquet(R + 'ticker_snapshots_monthend.parquet', columns=['snap', 'ticker', 'name', 'type', 'cik', 'market', 'active_flag'])
    # delisted tickers persist in later snapshots with active_flag False; keep only listed months or the window runs to today
    m = m[(m.market == 'stocks') & (m.type.isin(['CS', 'ADRC']) | m.type.isna()) & m.active_flag.fillna(True).astype(bool)]
    m = m[~m.ticker.str.contains('[a-z]', regex=True, na=True)].copy()
    m['nn'] = m.name.map(norm)
    m = m[m.nn.str.len() >= 3]
    m = m.groupby(['nn', 'ticker', 'cik'], dropna=False).agg(name=('name', 'last'), first_snapshot=('snap', 'min'),
                                                            last_snapshot=('snap', 'max')).reset_index()
    m['first_snapshot'] = pd.to_datetime(m.first_snapshot)
    m['last_snapshot'] = pd.to_datetime(m.last_snapshot)
    return m


def process_zip(path, m):
    keep = set(m.nn)
    z = zipfile.ZipFile(path)
    csvs = [n for n in z.namelist() if n.endswith('.csv')]
    # pass 1: parent UEI -> matched name, so subsidiaries filed under a listed parent's UEI inherit it
    uei = {}
    for n in csvs:
        for ch in pd.read_csv(z.open(n), usecols=['recipient_parent_uei', 'recipient_parent_name', 'recipient_uei',
                                                  'recipient_name'], dtype=str, chunksize=1_000_000):
            for u_, nm in ((ch.recipient_parent_uei, ch.recipient_parent_name), (ch.recipient_uei, ch.recipient_name)):
                k = pd.DataFrame({'u': u_, 'n': nm.map(norm)}).dropna().drop_duplicates()
                k = k[k.n.isin(keep)]
                uei.update(dict(zip(k.u, k.n)))
    out = []
    for n in csvs:
        for ch in pd.read_csv(z.open(n), usecols=COLS, dtype=str, chunksize=500_000):
            pn = ch.recipient_parent_name.map(norm)
            rn = ch.recipient_name.map(norm)
            nn = pn.where(pn.isin(keep), rn.where(rn.isin(keep)))
            ch['match'] = nn.notna().map({True: 'name', False: 'parent_uei'})
            ch['nn'] = nn.fillna(ch.recipient_parent_uei.map(uei))
            ch = ch[ch.nn.notna()]
            if len(ch):
                out.append(ch)
    if not out:
        return pd.DataFrame()
    d = pd.concat(out, ignore_index=True)
    d['action_date'] = pd.to_datetime(d.action_date, errors='coerce')
    d = d.merge(m, on='nn', how='left')
    ad = d.action_date
    inwin = (ad >= d.first_snapshot - pd.Timedelta(days=31)) & (ad <= d.last_snapshot + pd.Timedelta(days=31))
    d['_w'] = inwin.astype(int)
    d = d.sort_values(['contract_transaction_unique_key', '_w', 'last_snapshot']).drop_duplicates(
        'contract_transaction_unique_key', keep='last')
    d['ticker_window_ok'] = d._w.astype(bool)
    d = d.drop(columns=['_w', 'first_snapshot', 'last_snapshot'])
    d['federal_action_obligation'] = pd.to_numeric(d.federal_action_obligation, errors='coerce')
    for c in ['initial_report_date', 'last_modified_date']:
        d[c] = pd.to_datetime(d[c], errors='coerce', utc=True)
    dod = d.awarding_agency_code.eq('097')
    base = d.initial_report_date.fillna(d.action_date.dt.tz_localize('UTC'))
    rel = d.action_date.dt.tz_localize('UTC') + pd.Timedelta(days=90)
    av = base.where(~dod, pd.concat([base, rel], axis=1).max(axis=1))
    d['available_at'] = av.dt.floor('D') + pd.Timedelta(hours=36)
    d['available_at_basis'] = (d.initial_report_date.isna().map({True: 'action_date', False: 'initial_report_date'})
                               + dod.map({True: '+dod90', False: ''}))
    d['is_dod'] = dod
    return d.rename(columns={'name': 'issuer_name', 'nn': 'name_norm'})


def fy_zip(fy):
    import requests
    r = requests.post('https://api.usaspending.gov/api/v2/bulk_download/list_monthly_files/',
                      json={'agency': 'all', 'fiscal_year': fy, 'type': 'contracts'}, timeout=60).json()
    u = [x['url'] for x in r['monthly_files'] if '_Full_' in x['file_name']]
    return u[0] if u else None


def run_fy(fy, m):
    os.makedirs(PARTS, exist_ok=True); os.makedirs(TMP, exist_ok=True)
    u = fy_zip(fy)
    if not u:
        print('FY', fy, 'no archive', flush=True); return
    p = TMP + os.path.basename(u)
    subprocess.run(['curl', '-sS', '-L', '--retry', '8', '--retry-all-errors', '--retry-delay', '20', '-C', '-', '-o', p, u], check=True)
    d = process_zip(p, m)
    os.remove(p)
    d.to_parquet(PARTS + f'FY{fy}.parquet', index=False)
    print('FY', fy, len(d), 'rows', d.ticker.nunique() if len(d) else 0, 'tickers', flush=True)


def combine():
    """Merge the per-FY parts: keep the newest last_modified_date per contract_transaction_unique_key (NaT wins, as pandas sorted it last;
    ties: the later FY file, then the later row, as the stable sort did), order by available_at, ticker. Bounded (11-29; the pandas concat
    of 27.9M rows OOMed at 8Gi, and a one-shot DuckDB sort of the wide rows spilled >12 GB): 1) DuckDB picks the winners and their output
    position from narrow columns only; 2) each FY part keeps its winners, tagged with the position, sorted, to TMP; 3) the output is written
    in position chunks, each read from the per-FY files by row-group statistics. Batches are cast to the parts' schema (timestamp[ns])."""
    import duckdb, shutil, pyarrow as pa, pyarrow.parquet as pq, pyarrow.compute as pc
    fs = sorted(f for f in os.listdir(PARTS) if f.endswith('.parquet'))
    sch = pq.read_schema(PARTS + fs[0]).remove_metadata()
    w_dir = TMP + 'combine/'; shutil.rmtree(w_dir, ignore_errors=True); os.makedirs(w_dir + 'duck')
    def used():   # temp high-water report for cluster (emptyDir sizing)
        return round(sum(os.path.getsize(os.path.join(r, f)) for r, _, fl in os.walk(TMP) for f in fl) / 2**30, 2)
    def note(msg):   # USA_PROGRESS: a file outside the pod, so an eviction still leaves the last phase and its tmp size
        line = f"{pd.Timestamp.now('UTC'):%H:%M:%S} {msg} tmp_gb={used()}"; print(line, flush=True)
        if os.environ.get('USA_PROGRESS'): open(os.environ['USA_PROGRESS'], 'a').write(line + '\n')
    con = duckdb.connect(config={'memory_limit': os.environ.get('USA_DUCK_MEM', '3GB'), 'threads': 2, 'temp_directory': w_dir + 'duck',
                                 'max_temp_directory_size': os.environ.get('USA_DUCK_TMP_MAX', '2GB'), 'preserve_insertion_order': False})
    # narrow view; h1/h2 (64-bit hashes of the key) only FIND candidate duplicates: they collide (measured 11-29: 156 false pairs among
    # 27.9M keys, so DuckDB's two string hashes are not independent), and the ranking below partitions by the key string itself
    src = ' UNION ALL '.join(f"""SELECT contract_transaction_unique_key k, hash(contract_transaction_unique_key) h1, hash(contract_transaction_unique_key || '#') h2,
                                 last_modified_date lm, available_at av, ticker tk, {n} AS fy, file_row_number rn
                                 FROM read_parquet('{PARTS + f}', file_row_number=true)""" for n, f in enumerate(fs))
    con.execute(f"CREATE VIEW src AS {src}")
    note('combine start')
    # keys in more than one row: a hash aggregate (no window over all rows), then rank only those rows
    con.execute("CREATE TABLE dup AS SELECT h1, h2 FROM src GROUP BY h1, h2 HAVING count(*) > 1")
    con.execute("""CREATE TABLE lose AS SELECT fy, rn FROM (SELECT s.fy, s.rn, row_number() OVER (PARTITION BY s.k
                   ORDER BY s.lm DESC NULLS FIRST, s.fy DESC, s.rn DESC) r FROM src s SEMI JOIN dup USING (h1, h2)) WHERE r > 1""")
    note('combine dup candidates %d losers %d' % (con.execute('SELECT count(*) FROM dup').fetchone()[0], con.execute('SELECT count(*) FROM lose').fetchone()[0]))
    con.execute(f"""COPY (SELECT fy, rn, row_number() OVER (ORDER BY av NULLS LAST, tk NULLS LAST, lm NULLS LAST, fy, rn) - 1 AS pos
        FROM (SELECT fy, rn, av, tk, lm FROM src ANTI JOIN lose USING (fy, rn))) TO '{w_dir}win.parquet' (FORMAT PARQUET)""")
    total = con.execute(f"SELECT count(*) FROM read_parquet('{w_dir}win.parquet')").fetchone()[0]
    note('combine ordered %d' % total)
    con.close(); shutil.rmtree(w_dir + 'duck', ignore_errors=True)
    for n, f in enumerate(fs):
        w = pq.read_table(w_dir + 'win.parquet', filters=[('fy', '=', n)], columns=['rn', 'pos'])
        t = pq.read_table(PARTS + f).take(w['rn']).append_column('_pos', w['pos'])
        t = t.sort_by('_pos'); pq.write_table(t, w_dir + f'fy{n}.parquet', row_group_size=200_000); del t, w
    note('combine per-FY written')
    CH = 1_000_000; wr = pq.ParquetWriter(OUT + '.part', sch); n_out = 0
    for lo in range(0, total, CH):
        parts = [pq.read_table(w_dir + f'fy{n}.parquet', filters=[('_pos', '>=', lo), ('_pos', '<', lo + CH)]) for n in range(len(fs))]
        t = pa.concat_tables([x for x in parts if x.num_rows]).sort_by('_pos'); del parts
        wr.write_table(t.drop_columns(['_pos']).cast(sch)); n_out += t.num_rows; del t
    note('combine assembled')
    wr.close(); os.replace(OUT + '.part', OUT); shutil.rmtree(w_dir, ignore_errors=True)
    t = pq.read_table(OUT, columns=['ticker', 'action_date'])
    print('combined', n_out, pc.count_distinct(t['ticker']).as_py(), pc.min(t['action_date']).as_py(), pc.max(t['action_date']).as_py(), flush=True)


if __name__ == '__main__':
    a = sys.argv[1:]
    if a[:1] == ['--zip']:
        d = process_zip(a[1], names())
        print(len(d), d.ticker.nunique()); print(d.groupby('ticker').federal_action_obligation.sum().nlargest(10))
        print(d[['action_date', 'initial_report_date', 'available_at', 'available_at_basis']].head())
    elif a[:1] == ['combine']:
        combine()
    else:
        cur = (dt.date.today() + dt.timedelta(days=92)).year
        fys = list(range(2008, cur + 1)) if a[:1] == ['all'] else [int(x) for x in a]
        m = names()
        for fy in fys:
            run_fy(fy, m)
        combine()
