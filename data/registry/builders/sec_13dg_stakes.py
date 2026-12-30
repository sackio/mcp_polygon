"""SC 13D/13D/A and SC 13G/13G/A filing-level history (apis seat's stakes export, 2013+) -> refdata/sec_13d_filings.parquet, sec_13g_filings.parquet.
Source: /mnt/nas/data/code/apis/stakes/export/sc13{d,g}.jsonl.gz (one row per accession; apis owns the scrape). Usage: sec_13dg_stakes.py [d|g|both]
available_at = when a live reader can have the filing (_apis_util.edgar_release: acceptance + 5 min; 06:10 ET on the filing date if EDGAR held it overnight; navigator a3d5a408 2026-12-23). acceptedAt = SEC header acceptance time, America/New_York; available_at is filedDate 23:59 ET where acceptedAt is missing. Rows apis could not parse (no dates) are dropped."""
import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import datetime,os,sys,pandas as pd
from _apis_util import edgar_release,check_release
from _edgar_calendar import is_open
def last_open(now=None):
    """The last day before `now` (ET) on which EDGAR was open: every such day has 13D and 13G filings, so a file ending earlier lacks a day."""
    x=(now or pd.Timestamp.now('America/New_York')).date()-datetime.timedelta(1)
    while not is_open(x):x-=datetime.timedelta(1)
    return x
STALE=[]
S='/mnt/nas/data/code/apis/stakes/export/sc13{}.jsonl.gz';D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_13{}_filings.parquet'
for k in ('dg' if (sys.argv[1:] or ['both'])[0]=='both' else sys.argv[1]):
    if not os.path.exists(S.format(k)):print(k,'missing');continue
    d=pd.read_json(S.format(k),lines=True,dtype=False,convert_dates=False)
    n0=len(d);d=d[d.acceptedAt.notna()|d.filedDate.notna()]  # apis parseStatus 'not found': accession only, no content
    for c in ('accession','filerCik','targetCik','cusip','ticker'):d[c]=d[c].where(d[c].notna(),None).map(lambda v:None if v is None else str(v))
    d['acceptedAt']=pd.to_datetime(d.acceptedAt).dt.tz_localize('America/New_York',ambiguous='NaT',nonexistent='NaT')
    d['filedDate']=pd.to_datetime(d.filedDate).dt.date
    d['available_at']=edgar_release(d.acceptedAt,d.filedDate).dt.tz_convert('America/New_York').fillna(pd.to_datetime(d.filedDate).dt.tz_localize('America/New_York')+pd.Timedelta(hours=23,minutes=59))
    d=d.drop_duplicates('accession').sort_values('available_at')
    check_release(d,'available_at','acceptedAt','sec_13%s_filings'%k)
    # ticker = SEC's mapping today; ticker_asof = the target's ticker as listed on the filing date, null when none (same rule as sec_filing_events.py; quantum-data 2bb133d3)
    if k in 'dg':
        from sec_company_facts import listing
        x=pd.DataFrame({'_i':d.index,'cik':pd.to_numeric(d.targetCik,errors='coerce'),'f':pd.to_datetime(d.filedDate).astype('datetime64[ns]')}).dropna();x['cik']=x.cik.astype('int64')
        l=listing();l['snap_ts']=l.snap_ts.astype('datetime64[ns]');x=pd.merge_asof(x.sort_values('f'),l,left_on='f',right_on='snap_ts',by='cik',direction='backward')
        d['ticker_asof']=x.set_index('_i').ticker.reindex(d.index)
    d.to_parquet(D.format(k),index=False);print(k,'rows',len(d),'dropped_unparsed',n0-len(d),d.filedDate.dropna().min(),d.filedDate.dropna().max(),'no_filedDate',d.filedDate.isna().sum())
    if d.filedDate.dropna().max()<last_open():STALE.append(f'sec_13{k}_filings ends {d.filedDate.dropna().max()}, EDGAR was open {last_open()}')
if STALE:sys.exit('MISSING DAY (file written with what apis has; rerun once stakes/export holds the day): '+'; '.join(STALE))  # 2026-12-30: SEC's form.idx was a day late and the export said "0 to fetch", rc 0
