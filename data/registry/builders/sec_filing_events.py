"""SEC EDGAR filing events via apis sec-filing-events -> refdata/sec_filing_events.parquet (+ sec_filing_events_slices.parquet).
Event groups pulled per filed day: 8-K (items), 13D/13G, 144, offerings (424B/S-1/S-3/F-1/F-3), effectiveness (EFFECT), late filings (NT).
Cols: accession, form, filedDate, acceptanceDateTime (UTC), available_at (when a live reader can have it: _apis_util.edgar_release, 12-23; until then it equaled acceptanceDateTime), company, tickers (;), cik, otherParties (;), items (;), itemDescriptions (;),
periodOfReport, fileNumbers, sic, stateOfIncorporation, url, captured_at.
LIMITS: gateway caps each call at 500 rows. The 'offerings' group is dominated by 424B2 structured-note prospectuses and truncates on most days (slices table records n_rows + truncated per day/group);
other groups rarely truncate. 8-K counts per day looked LOW vs EDGAR totals on 2026-10-14 (177) - not verified against the daily index, treat coverage as unaudited.
Depth: backfill from 2026-08-03 only (each day costs ~1-2 min through the gateway); extending to 2010+ needs the async Apify path (apis said maxItems up to 100000).
Nightly: re-pulls the last 3 filed days. Dedupe on accession+form.
--today (every 15 min 06:00-22:15 ET, quantum-data a4714065): pulls only today's filed day into the small sec_filing_events_today_v1.parquet, which keeps the
last 5 days so main + today has no hole before the 07:34 run; captured_at there = the first pull that saw the row. Same columns, main file untouched. Auth header read in place from apis .env.secret."""
import os,re,requests,pandas as pd,time
sys_=__import__('sys');sys_.path.insert(0,os.path.dirname(os.path.abspath(__file__)));from _apis_util import edgar_utc,edgar_release,check_release
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
def add_ticker_asof(d):
    # `tickers` is the apis CAPTURE-time list (Meta's Jan-2022 8-Ks say META; renamed 2022-06): look-ahead in a replay.
    # ticker_asof = the cik's ticker as listed at filing time (same listing as sec_shares_float_pit), null when none.
    from sec_company_facts import listing
    d=d.drop(columns=['ticker_asof'],errors='ignore');k=pd.to_numeric(d.cik,errors='coerce')
    x=pd.DataFrame({'_i':d.index,'cik':k,'filedDate':d.filedDate}).dropna(subset=['cik']);x['cik']=x.cik.astype('int64')
    x=pd.merge_asof(x.sort_values('filedDate'),listing(),left_on='filedDate',right_on='snap_ts',by='cik',direction='backward')
    d['ticker_asof']=x.set_index('_i').ticker.reindex(d.index);return d
S=open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()
K=re.search(r'=\s*(\S+)',S).group(1) if '=' in S else S.strip()
H={'X-RapidAPI-Proxy-Secret':K,'Content-Type':'application/json'}
G={'8-K':['8-K'],'13D13G':['13D/13G'],'144':['144'],'offerings':['offerings'],'effect':['effectiveness'],'late':['late filings']}
P=R+'sec_filing_events_v2.parquet';SP=R+'sec_filing_events_slices.parquet'  # v2 2026-10-31: acceptance re-localized from the ET wall clock (apis DST offset bug); v1 frozen
TODAY='--today' in sys_.argv
if TODAY:P=os.environ.get('SFE_OUT') or R+'sec_filing_events_today_v1.parquet'   # SFE_OUT, SFE_DAY: tests
FAILED=[]
def pull(day,et):
    for k in range(3):
        try:
            r=requests.post('http://192.168.1.168:8091/sec-filing-events/run',headers=H,json={'dateFrom':day,'dateTo':day,'eventTypes':et},timeout=280)
            if r.status_code==200:j=r.json();return j.get('items',[]),bool(j.get('truncated'))
        except Exception:pass
        time.sleep(4*(k+1))
    print('FAIL',day,et);FAILED.append(et);return [],None
old=pd.read_parquet(P) if os.path.exists(P) else None
sl=pd.read_parquet(SP) if os.path.exists(SP) else None
today=pd.Timestamp(os.environ['SFE_DAY']) if TODAY and 'SFE_DAY' in os.environ else pd.Timestamp.today().normalize()
start=today if TODAY else pd.Timestamp('2026-08-03') if old is None else today-pd.Timedelta(days=3)
if TODAY and old is not None:old=old[old.filedDate>=today-pd.Timedelta(days=5)].copy()
def save(rows,srows,old,sl):
    d=pd.DataFrame(rows)
    if len(d):
        for c in('tickers','otherParties','items','itemDescriptions','fileNumbers'):
            if c in d:d[c]=d[c].map(lambda v:';'.join(map(str,v)) if isinstance(v,list) else v)
        d['acceptanceDateTime']=edgar_utc(d.acceptanceDateTime)
        d['filedDate']=pd.to_datetime(d.filedDate);d['captured_at']=pd.Timestamp.now('UTC')
        d=d.rename(columns={'accessionNumber':'accession'})
        if old is not None:
            if TODAY:first=old.groupby(['accession','form']).captured_at.min().rename('_c').reset_index();d=d.merge(first,on=['accession','form'],how='left');d['captured_at']=d.pop('_c').fillna(d.captured_at)
            d=pd.concat([old,d],ignore_index=True)
        old=d.drop_duplicates(['accession','form'],keep='last');old['available_at']=edgar_release(old.acceptanceDateTime,old.filedDate)
        old=old.sort_values(['available_at','accession']).reset_index(drop=True)
        # fallback for rows with no acceptance time at source (registry avail_col list, first non-null wins): end of the filed day ET.
        # EFFECT is accepted ~00:16 ET the NEXT BUSINESS DAY after its filedDate (18,384 timed rows, measured 11-18: lag 1d 75%, 3d (Fri) 20%,
        # 4d+ 4%) -> filedDate + 2 business days 02:00 ET (covers one holiday; 02:00 never DST-ambiguous); ~0.4% of timed EFFECT rows are later still (holiday runs).
        fb=old.filedDate.dt.normalize()+pd.Timedelta(hours=23,minutes=59);ef=old.form=='EFFECT'
        fb[ef]=old.filedDate[ef].dt.normalize()+pd.offsets.BDay(2)+pd.Timedelta(hours=2)
        old['available_at_filed_2359']=fb.dt.tz_localize('America/New_York',nonexistent='shift_forward').dt.tz_convert('UTC')
        old=add_ticker_asof(old)
        check_release(old,'available_at','acceptanceDateTime',P)
        if TODAY:   # the main file's column order and types, also when a column is all null today
            import pyarrow as pa,pyarrow.parquet as pq
            sc=pq.read_schema(R+'sec_filing_events_v2.parquet').remove_metadata();pq.write_table(pa.Table.from_pandas(old[sc.names],schema=sc,preserve_index=False),P+'.part')
        else:old.to_parquet(P+'.part',index=False)
        os.replace(P+'.part',P)
    if TODAY:return old,sl
    s=pd.DataFrame(srows,columns=['filedDate','grp','n_rows','truncated'])
    if len(s):
        s['filedDate']=pd.to_datetime(s.filedDate)
        sl=s if sl is None else pd.concat([sl,s],ignore_index=True).drop_duplicates(['filedDate','grp'],keep='last')
        sl.to_parquet(SP+'.part',index=False);os.replace(SP+'.part',SP)
    return old,sl
rows=[];srows=[];n=0
for day in pd.bdate_range(start,today):
    for g,et in G.items():
        it,tr=pull(str(day.date()),et);rows+=it;srows.append((str(day.date()),g,len(it),tr))
    n+=1
    if n%3==0:old,sl=save(rows,srows,old,sl);rows=[];srows=[]
old,sl=save(rows,srows,old,sl)
if TODAY and old is None:print('today: no filings yet');sys_.exit(1 if FAILED else 0)
print(len(old),old.form.value_counts().head(6).to_dict(),old.filedDate.min().date(),old.filedDate.max().date())
if TODAY and FAILED:sys_.exit(f"{len(FAILED)} of {len(G)} groups failed: {FAILED}")
