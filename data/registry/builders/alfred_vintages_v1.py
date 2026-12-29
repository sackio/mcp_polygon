#!/usr/bin/env python3
"""alfred_vintages_v1: ALFRED vintages for engine-scaling B2 (quantum-navigator 12-03 1bc6c6b4, d83b0aad): cbgloballiq book series (tradedesk book_cbgloballiq.py:112) + PCE, core PCE, GDP, real GDP, fed funds (CPI/core CPI/UNRATE/PAYEMS are in alfred_cpi_ppi_vintages / alfred_labor_retail_vintages; yields in treasury_curve) from ALFRED -> refdata/alfred_vintages_v1.parquet. Keeps EVERY vintage (realtime_start..realtime_end), not first+latest: a read at t takes, per (series,date), the row with realtime_start <= t < realtime_end.
Clamp: realtime_start >= next Fed business day after date (inferred=True where clamped). Cols: series, date, value, realtime_start (inferred=True: series not served with vintages, realtime_start = next Fed business day after date (12-03: was date+1d, so a Friday DFF was visible Saturday); ALFRED first date the value was published = available_at, date only), realtime_end, available_at (UTC, realtime_start+1d 00:00 America/New_York = end of the ET release day; ALFRED gives the day, not the time), pit_floor (True when realtime_start is the series' ALFRED tracking floor, i.e. NOT a true release date).
Every run pulls the full history but only ADDS rows (12-29, _keep_held.alfred): a row once written stays as written, realtime_end included
(null = not yet replaced when first written; read the newest row with available_at <= t, never realtime_end). A value FRED changed under the same
vintage, or in a series it serves without vintages, is a new row stamped the day we first saw it, inferred=True. FRED_API_KEY read from mind/.env, never printed."""
import json,os,re,sys,time,urllib.request,urllib.error,pandas as pd
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
fk=re.search(r'^FRED_API_KEY=(.*)$',open('/mnt/nas/data/code/mind/.env').read(),re.M).group(1).strip().strip('"\'')
S0=['ECBASSETSW','JPNASSETS','WALCL','DEXUSEU','DEXJPUS','PCEPI','PCEPILFE','GDP','GDPC1','FEDFUNDS','DFF','DFEDTARU','DFEDTARL','DTB3','CPIAUCSL','CPILFESL','DCOILWTICO','BAMLH0A0HYM2',
    # 12-25 thread-quantum-library-10: series its compiled rules read, so they need no live FRED call (UMCSENT comes from macro-refs)
    'ACTLISCOUUS','BAMLC0A0CM','BOGZ1FL153064486Q','CUSR0000SEHA','DGASNYH','DGS3','DTB4WK','ECBDFR','FEDTARMD','FRBKCLMCILA','HHMSDODNS','HNFSUSNSA','M1V','RVAMA','RVASPI','WPU0652','GEPUCURRENT',
    'BOGZ1FL075035503Q','RAILFRTINTERMODAL','RESPPLLOPNWW','CUSR0000SAS4']  # 12-08 navigator 74ec069c: fed funds target range (from 2008-12-16; DFEDTAR before), sevo asof:MACRO:fedfunds_target
# 12-10 quantum-data (navigator 17ddab8c evolver aliases): CPIAUCSL/CPILFESL = CPI/core CPI index level as filed (navigator 12-09 ruling), DCOILWTICO = WTI, BAMLH0A0HYM2 = HY OAS
# 12-10 quantum-data (navigator a6517b1a item 4, memo 8adf009b): DTB3 = the 3-month T-bill rate qf-library cost_model hard-coded as cash_yield 405 bps
# 12-06 (navigator 9b146917 via quantum-data a7beac42/3ed3b1d1, plan:P20): plus every FRED id the strategy-evolver's macro-refs.json
# names as alfred_vintages_v1[series=X], read at run time so the list follows that file (~82 ids). A missing/unreadable file keeps S0.
MR='/mnt/nas/data/quantum/lab/strategy-evolver/pilot-100/tools/macro-refs.json'
try:S=S0+sorted({m.group(1) for v in json.load(open(MR))['refs'].values() for x in v for m in [re.fullmatch(r'alfred_vintages_v1\[series=([A-Za-z0-9_]+)\]',x)] if m}-set(S0))
except (OSError,ValueError,KeyError) as e:print('macro-refs unreadable, base list only:',e);S=S0
def req(s,extra,off):
    u=f'https://api.stlouisfed.org/fred/series/observations?series_id={s}&file_type=json{extra}&limit=100000&offset={off}&api_key={fk}'
    for i in range(4):
        time.sleep(0.6)   # FRED allows 120 requests/min
        try:return json.load(urllib.request.urlopen(u,timeout=180))
        except urllib.error.HTTPError as e:
            if e.code==400:return None
            time.sleep(5*(i+1))
        except Exception:time.sleep(5*(i+1))
    raise SystemExit('FAIL '+s)
def get(s):
    rows=[];off=0;ex='&realtime_start=1776-07-04&realtime_end=9999-12-31'
    while True:
        r=req(s,ex,off)
        if r is None:
            if off:break
            r=req(s,'',0)   # no vintage history served: plain latest, availability inferred
            if r is None:return []
            for o in r['observations']:o['realtime_start']=None;o['realtime_end']='9999-12-31'   # 12-27 quantum-data 953bee42: FRED sends the date of the read here, so every fetch changed DFEDTARL/DFEDTARU's old rows
            return r['observations']
        ob=r['observations'];rows+=ob;off+=len(ob)
        if off>=r['count'] or not ob:break
    return rows
# 12-25 thread-quantum-library-10: FRED switched these between billions and millions of USD partway through their vintages. Every vintage is
# served in the unit the file already holds (after a new switch, convert the NEW vintages back, since held rows stay): (first vintage, vintage it ended before, factor) on ALFRED's own realtime_start, applied before the clamp.
UNITS={'WTREGEN':('1776-07-04','2025-11-13',1e3),'WCURCIR':('1776-07-04','2025-11-13',1e3),'TOTALSL':('1776-07-04','2025-02-07',1e3),
    'HHMSDODNS':('1776-07-04','2026-01-09',1e3),'RVAMA':('2018-11-01','2021-03-25',1e-3),'RVASPI':('2018-11-01','2021-03-25',1e-3)}
def unit_jumps(d):
    """[(vintage, median ratio, dates)] where a vintage's re-released dates moved over 100x: a unit switch UNITS does not cover."""
    x=d.sort_values(['date','realtime_start']);q=x.value/x.groupby('date').value.shift();ok=q.notna()&(q.abs()>0)&(q.abs()!=float('inf'))
    g=q[ok].abs().groupby(x.realtime_start[ok]).agg(['median','size']);g=g[((g['median']>100)|(g['median']<0.01))&(g['size']>=10)]  # a switch restates the whole history; RECPROUSM156N (near-zero percents) really moved 1600x on 2 dates
    return [(str(k)[:10],float(a),int(n)) for k,a,n in g.itertuples()]
out=[];jumps={};plain=set()
for s in S:
    d=pd.DataFrame(get(s))
    if d.empty:print(s,'EMPTY');continue
    d=d[d.value!='.'].copy();d['value']=d.value.astype(float);d['series']=s;d['realtime_end']=d.get('realtime_end','9999-12-31')
    if d.realtime_start.isna().all():d['realtime_start']=(pd.to_datetime(d.date)+pd.offsets.CustomBusinessDay(calendar=__import__('pandas.tseries.holiday',fromlist=['x']).USFederalHolidayCalendar())).dt.strftime('%Y-%m-%d');d['inferred']=True;plain.add(s)
    else:
        d=d.sort_values(['date','realtime_start']);d['inferred']=False
        if s in UNITS:a,b,f=UNITS[s];d.loc[(d.realtime_start>=a)&(d.realtime_start<b),'value']*=f
        if j:=unit_jumps(d):jumps[s]=j
    out.append(d[['series','date','value','realtime_start','realtime_end','inferred']])
    print(s,len(d),d.date.min(),d.date.max(),flush=True)
if jumps:raise SystemExit(f'FAIL unit switch not in UNITS, file left as it was: {jumps}')
v=pd.concat(out,ignore_index=True)
for c in('date','realtime_start'):v[c]=pd.to_datetime(v[c])
v['realtime_end']=v.realtime_end.where(v.realtime_end!='9999-12-31',None)
nb=v.date+pd.offsets.CustomBusinessDay(calendar=__import__('pandas.tseries.holiday',fromlist=['x']).USFederalHolidayCalendar())
PROJ={'FEDTARMD','GDPPOT'}  # 12-25: forecasts, published before the period they are dated; the clamp hid each until then and gave its vintages one stamp
early=(v.realtime_start<nb)&~v.series.isin(PROJ);v.loc[early,'realtime_start']=nb[early];v.loc[early,'inferred']=True  # 12-03: ALFRED tags DEXJPUS 2005-06-29..2014-03-07 with the 2005-06-28 vintage (2,184 rows visible before they existed); no value is visible before the next Fed business day after its date
fl=v.groupby('series').realtime_start.transform('min');v['pit_floor']=(v.realtime_start==fl)&~v.inferred
v['available_at']=(v.realtime_start+pd.Timedelta(days=1)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')  # 12-03 pd3: end of the ET release day (was realtime_start 00:00Z = 19:00-20:00 ET the day BEFORE release: look-ahead)
P=D+'alfred_vintages_v1.parquet'
if os.path.exists(P):
    import _keep_held
    v,n=_keep_held.alfred(pd.read_parquet(P),v,pd.Timestamp.now('America/New_York').strftime('%Y-%m-%d'),plain);print('kept',n)
    if jumps:={s:j for s,g in v.groupby('series') if (j:=unit_jumps(g))}:raise SystemExit(f'FAIL held and new rows of a series are in different units, file left as it was: {jumps}')
v.to_parquet(D+'alfred_vintages_v1.parquet.part',index=False)
os.replace(D+'alfred_vintages_v1.parquet.part',D+'alfred_vintages_v1.parquet')
print('rows',len(v),'floor rows',int(v.pit_floor.sum()))
print(v.groupby('series').agg(n=('date','size'),d0=('date','min'),d1=('date','max'),fl=('realtime_start','min'),floor=('pit_floor','sum')).to_string())
