#!/usr/bin/env python3
"""Daily refresh of small macro/rate files in data/refdata: treasury_yields_daily (Massive REST), FRED dtb3/dgs10/fed_funds/nasdaqcom. Keys: POLYGON_API_KEY in repo .env, FRED_API_KEY from mind/.env (never copied)."""
import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import json,re,os,urllib.request,pandas as pd
R=os.path.dirname(os.path.abspath(__file__));D=R+'/../refdata/'
env=lambda p,k: re.search(rf'^{k}=(.*)$',open(p).read(),re.M)[1].strip('"\'')
pk=env(R+'/../../.env','POLYGON_API_KEY');fk=env('/mnt/nas/data/code/mind/.env','FRED_API_KEY')
def _macro():   # one failing FRED/Massive call must not abort the builders below (10-25: DFF HTTP error killed the whole run)
    j=json.load(urllib.request.urlopen(urllib.request.Request('https://api.massive.com/fed/v1/treasury-yields?date.gte='+(pd.Timestamp.today()-pd.Timedelta(days=14)).strftime('%Y-%m-%d')+'&limit=100&sort=date.asc',headers={'Authorization':'Bearer '+pk}),timeout=60))
    r=pd.DataFrame(j['results']);old=pd.read_parquet(D+'treasury_yields_daily.parquet');n=r[[c for c in old.columns if c in r.columns]]
    n=n[~n.date.isin(old.date)].copy();n['available_at']=[max(pd.Timestamp(str(x)[:10]+' 21:00',tz='America/New_York'),pd.Timestamp.now(tz='America/New_York').floor('s')) for x in n.date]   # max(D 21:00 ET, landed) (quantum-reviewer 4093064a)
    new=pd.concat([old,n]).sort_values('date');new.to_parquet(D+'treasury_yields_daily.parquet',index=False);print('treasury',new.date.max())   # append-only, first write kept (versioned; 0 restated cells across 22 captures 11-14..11-27, massive 11-28)
    def fred(s):
        u=f'https://api.stlouisfed.org/fred/series/observations?series_id={s}&file_type=json&api_key={fk}'
        for k in range(4):
            try:o=json.load(urllib.request.urlopen(u,timeout=60))['observations'];break
            except Exception:
                if k==3:raise
                __import__('time').sleep(15*(k+1))
        d=pd.DataFrame(o);d=d[d.value!='.'];d['value']=d.value.astype(float);return d.set_index('date').value
    t=fred('DTB3').rename('dtb3_secondary_mkt_pct').reset_index();t.to_parquet(D+'fred_dtb3_daily.parquet',index=False);print('dtb3',t.date.max())
    t=fred('DGS10').rename('dgs10_pct').reset_index();t.to_parquet(D+'fred_dgs10_daily.parquet',index=False);print('dgs10',t.date.max())
    t=fred('NASDAQCOM').rename('nasdaq_comp').reset_index();t.to_parquet(D+'fred_nasdaqcom_daily.parquet',index=False);print('nasdaqcom',t.date.max())
    x=pd.DataFrame({'effr':fred('DFF'),'target_1982_2008':fred('DFEDTAR'),'target_upper_2008p':fred('DFEDTARU'),'target_lower_2008p':fred('DFEDTARL')}).reset_index().rename(columns={'index':'date'});x.to_parquet(D+'fred_fed_funds_daily.parquet',index=False);print('fedfunds',x.date.max())
    t=fred('DCOILWTICO').rename('wti_usd_bbl').reset_index();t.to_parquet(D+'fred_wti_daily.parquet',index=False);print('wti',t.date.max())
    t=fred('DCOILBRENTEU').rename('brent_usd_bbl').reset_index();t.to_parquet(D+'fred_brent_daily.parquet',index=False);print('brent',t.date.max())
    t=fred('ICSA').rename('icsa_initial_claims_sa').reset_index();t.to_parquet(D+'fred_icsa_weekly.parquet',index=False);print('icsa',t.date.max())
    for n,sid,c in [('fred_hy_oas_daily','BAMLH0A0HYM2','hy_oas_pct'),('fred_ig_oas_daily','BAMLC0A0CM','ig_oas_pct')]:
        t=fred(sid).rename(c).reset_index();import os;o=pd.read_parquet(D+n+'.parquet') if os.path.exists(D+n+'.parquet') else None;t=(pd.concat([o[~o.date.isin(t.date)],t]).sort_values('date') if o is not None else t);t.to_parquet(D+n+'.parquet',index=False)  # FRED serves only a rolling ~3y window of ICE OAS: accumulate;print(n,t.date.min(),t.date.max(),len(t))
    # Moody's corporate yields vs 10y: monthly (BAA,AAA 1919+) and daily (DBAA,DAAA 1986+), spread vs DGS10 (1962+)
    m=pd.DataFrame({'baa_pct':fred('BAA'),'aaa_pct':fred('AAA')}).reset_index().rename(columns={'index':'date'})
    dd=pd.DataFrame({'baa_pct':fred('DBAA'),'aaa_pct':fred('DAAA'),'dgs10_pct':fred('DGS10')}).reset_index().rename(columns={'index':'date'})
    dd=dd.dropna(subset=['baa_pct','aaa_pct']);dd['baa_minus_10y']=dd.baa_pct-dd.dgs10_pct;dd['aaa_minus_10y']=dd.aaa_pct-dd.dgs10_pct
    m.to_parquet(D+'fred_moodys_baa_aaa_monthly.parquet',index=False);dd.to_parquet(D+'fred_moodys_baa_aaa_daily.parquet',index=False);print('moodys',m.date.min(),m.date.max(),dd.date.min(),dd.date.max())
    # book_cbgloballiq set (tradedesk-11): central-bank balance sheets + FX, one file per series (different frequencies)
    for sid,n,c in [('WALCL','fred_walcl_weekly','walcl_musd'),('ECBASSETSW','fred_ecbassetsw_weekly','ecbassets_meur'),('JPNASSETS','fred_jpnassets_monthly','jpnassets_100moyen'),('DEXUSEU','fred_dexuseu_daily','usd_per_eur'),('DEXJPUS','fred_dexjpus_daily','jpy_per_usd')]:
        t=fred(sid).rename(c).dropna().reset_index();t.to_parquet(D+n+'.parquet',index=False);print(n,t.date.min(),t.date.max(),len(t))
try:_macro()
except Exception as _e:print('MACRO FAILED',repr(_e)[:300],flush=True)
import subprocess,sys,os as _os,datetime as _dt
# 11-17: per-builder resume markers. k8s kills the whole container on any cgroup OOM, so one heavy builder ended every retry at the
# same point. On retry: skip builders that finished today; SKIP-and-name a builder that started but never finished (it killed the pod).
_RM=_os.path.join(_os.path.dirname(_os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))),'.cache','regen',_dt.date.today().isoformat()+'.misc.')
_os.makedirs(_os.path.dirname(_RM),exist_ok=True);_orun=subprocess.run
def _run(a,*k,**kw):
    b=next((_os.path.basename(x) for x in (a if isinstance(a,(list,tuple)) else [a]) if str(x).endswith('.py')),None)
    if not b:return _orun(a,*k,**kw)
    if _os.path.exists(_RM+b+'.done'):print('skip',b,'(done today)',flush=True);return subprocess.CompletedProcess(a,0)
    if _os.path.exists(_RM+b+'.start'):print('SKIPPED',b,'(died in an earlier attempt today: likely OOM; needs its own job)',flush=True);return subprocess.CompletedProcess(a,1)
    open(_RM+b+'.start','w').close();kw.setdefault('timeout',3600)   # 12-23: one builder on a dead source held up every builder after it
    try:r=_orun(a,*k,**kw)
    except subprocess.TimeoutExpired:print('TIMEOUT',b,'after',kw['timeout'],'s; going on to the next builder',flush=True);r=subprocess.CompletedProcess(a,124)
    open(_RM+b+'.done','w').close();return r
subprocess.run=_run
import subprocess,sys;subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','btc_issuance_refresh.py')],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','crypto_usd_daily_append.py')],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','ticker_reference_daily.py')],check=False)
# MOVED 2026-11-26 to its own CronJob massive-cik-ticker-map (07:00 ET daily; fails on error or 0 rows; quantum-navigator 8ef8896d): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','cik_ticker_map.py')],check=False)   # quantum-data 11-15: daily PIT snapshot (was a frozen one-off)
# 11-16: build_stock_day_aggs_adj runs from its own server5 cron at 17:25; here it OOM-killed the 6Gi regen pod right after cik_ticker_map
# subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','build_stock_day_aggs_adj.py')],check=False)
# 11-17 moved to massive-regen-heavy (server6 00:30, 4.5Gi; finra_shortvol_ftd pending a memory cut): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','etf_total_return_daily.py')],check=False)  # after adj closes; 10-29 tradedesk centralization
# 11-17 moved to massive-regen-heavy (server6 00:30, 4.5Gi; finra_shortvol_ftd pending a memory cut): subprocess.run([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','finra_shortvol_ftd.py'),'all'],check=False)
for _b in ('sp_index_membership.py','sp500_membership_pit.py'):   # 12-22: sp500_membership_pit after its sources (stale 53d, quantum-data f9acc03c)   # 11-17: finra_short_interest -> massive-regen-heavy   # 11-16: sec_13f_holdings + sec_insider_trades + sec_insider_edgar_tail removed (regen pod OOM-killed at 10Gi right after sp_index_membership); gets its own job
    subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','publish_outbox.py')],check=False)
for _b in ('nyfed_rates.py',):   # 11-17: cftc_cot -> massive-regen-heavy
    subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
# eia_bulk.py moved to its own server5 cron 06:10 daily (2026-10-28: ~10 GB RSS, silently died here since 10-23)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','econ_calendar.py')],check=False)
for _b in ('openfda_drug_approvals.py',):   # 11-17: clinicaltrials -> massive-regen-heavy
    subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','sponsor_ticker_map.py')],check=False)
for _b in ('alfred_labor_retail_first_print.py','alfred_cpi_ppi_first_print.py','econ_release_calendar_v2.py','calendar_pit.py','cleveland_nowcast.py'): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','openfda_device_510k.py')],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','treasury_curve.py')],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','enforcement_actions.py')],check=False)
# PAUSED 2026-11-08 Ben ask a2w (no code reader; claim by 11-15): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','legislation_tracker.py')],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','finra_ats_volume.py')],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','sec_filing_events.py')],check=False)
for _b in ('us_economic_releases.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('sp_index_announcements.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('occ_options_volume.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('treasury_auctions.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('exchange_listing_notices.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('conditions_ref_v1.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)   # was never scheduled (watchdog 12-15 STALE 5 d)
# tick_size_regime_v1 changes only on an exchange designation file; the daily half-cent watch is its check. NONE (rc 0) = the regime
# in the file still holds -> .checked; SEEN (rc 3) or COULD-NOT-CHECK (rc 2) leaves it to age STALE so the watchdog raises it.
if subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','tick_size_halfcent_watch.py')],check=False).returncode==0:
    open(D+'tick_size_regime_v1.parquet.checked','w').write(__import__('time').strftime('%Y-%m-%dT%H:%M:%S'))
for _b in ('ticker_snapshots_monthend.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('fed_communications.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('fda_adcom_meetings.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('financials_bulk_pit.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('crypto_usd_1h.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('crypto_perp_funding.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
# 11-17 moved to massive-regen-heavy (server6 00:30, 4.5Gi; finra_shortvol_ftd pending a memory cut): for _b in ('benzinga_news_sentiment.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('us_trading_halts.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('tsa_bts_travel.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('cboe_options_stats.py','cboe_vix_term_structure_pit_v1.py'): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('public_co_subsidiaries.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('us_drought_monitor.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('congress_trades.py','congress_ptr_public.py'): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
# PAUSED 2026-11-08 Ben ask a2w (no code reader; claim by 11-15): for _b in ('us_trade_hs.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('cb_rates.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b),'daily'],check=False)
# PAUSED 2026-11-08 Ben ask a2w (no code reader; claim by 11-15): for _b in ('singstat.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b),'daily'],check=False)
# PAUSED 2026-11-08 Ben ask a2w (no code reader; claim by 11-15): for _b in ('google_news_intl.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('bis_stats.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b),'daily'],check=False)
for _b in ('fx_daily_all.py','fx_majors_1h.py'): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
# PAUSED 2026-11-08 Ben ask a2w (no code reader; claim by 11-15): for _b in ('ishares_nav.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
# 11-17 moved to massive-regen-heavy (server6 00:30, 4.5Gi; finra_shortvol_ftd pending a memory cut): for _b in ('append_stock_day_minutes_v2.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False,cwd=os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders'))
# PAUSED 2026-11-08 Ben ask a2w (no code reader; claim by 11-15): for _b in ('stats_baltic_si.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b),'daily'],check=False)
for _b in ('fred_macro_vintages.py','fred_unrate.py','alfred_vintages_v1.py'): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('usda_wasde.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('sec_13d13g_stakes.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('spdr_nav.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b),'daily'],check=False)
for _b in ('copy_sector_etf_iv.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('treasury_yields_topup.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
# PAUSED 2026-11-08 Ben ask a2w (no code reader; claim by 11-15): for _b in ('private_jet_trips.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b),'daily'],check=False)
# PAUSED 2026-11-08 Ben ask a2w (no code reader; claim by 11-15): for _b in ('us_travel_advisories.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('reg_sho_threshold.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b),'daily'],check=False)
# PAUSED 2026-11-08 Ben ask a2w (no code reader; claim by 11-15): for _b in ('us_food_prices.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b),'daily'],check=False)
for _b in ('alpaca_crypto_daily.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)
for _b in ('stock_spread_daily_flags.py',): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders',_b)],check=False)   # flags follow v1 appends (thread-tradedesk-29 2026-11-08)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','nhc_hurricanes.py'),'daily'],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','fred_md_vintages.py'),'daily'],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','optionable_roots_monthly.py'),'daily'],check=False)
# PAUSED 2026-11-08 Ben ask a2w (no code reader; claim by 11-15): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','crypto_deribit_defillama.py'),'daily'],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','jgb_yields.py'),'daily'],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','eu_legislation.py'),'daily'],check=False)

# MOVED 2026-11-26 to its own CronJob massive-hyperliquid-snapshots (07:05 ET; fails the Job on 0 position rows or >5% failed calls; quantum-navigator ea490b6a)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','sec_13dg_stakes.py'),'both'],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','alfred_icsa_first_print.py')],check=False)
# PAUSED 2026-11-08 Ben ask a2w (no code reader; claim by 11-15): subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','nasdaq_noncompliant.py')],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','sec_8k_item301.py')],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','sec_8k_item103.py')],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','nfl_pbp.py')],check=False)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','exchange_listing_notices_v2.py')],check=False,env={**os.environ,'ELN_SYMBOL':'named'})
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','bls_data.py'),'auto'],check=False)  # bls_series_vintages; 10 of the 24/day free BLS queries
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','usda_barge_rates.py')],check=False)  # usda_barge_rates_weekly_v1 (tradedesk-13)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','usgs_stl_stage.py')],check=False)  # usgs_mississippi_stl_stage_daily_v1 (tradedesk-13)
subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'builders','ff49_industry_daily.py')],check=False)   # French refreshes ~monthly; daily re-pull is ~1 MB (watchdog 12-12: 73 d stale under 'manual')
