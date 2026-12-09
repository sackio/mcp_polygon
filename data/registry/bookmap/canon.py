import os, json,csv,re,collections as C,sys
D=os.path.dirname(os.path.abspath(__file__))+'/'
ids={r['id']:r for r in csv.DictReader(open(D+'../../refdata/_asof_index/_ids.tsv'),delimiter='\t')}
rows=[r for r in json.load(open(D+'rows.json')) if r.get('trading')]

# canonical nodes: id -> (kind, title, source, backing massive ids)
N={
# STREAMS (live = replay; same stream)
'stream.us_stock_trades':('stream','US stock trades (SIP)','quantum-data → engine',[]),
'stream.us_stock_quotes':('stream','US stock NBBO quotes (SIP)','quantum-data → engine',[]),
'stream.us_options':('stream','US options trades + quotes (OPRA)','quantum-data → engine',[]),
'stream.crypto':('stream','Crypto trades + quotes','quantum-data → engine',[]),
'stream.mind_events':('stream','mind analysis events only (extracted M&A, price moves, products, theses, index changes, stances, signals); vendor types read from massive','mind',['mind_events_v1']),
'stream.bellwether':('stream','Prediction-market books + trades','bellwether',[]),
# MASSIVE STORES (as-of)
'store.daily_bars':('store','Daily bars, unadjusted (massive REST day aggs, as-of)','massive',['stock_day_aggs_unadj_pit_v1']),
'store.corp_actions':('store','Splits + dividends, vintaged','massive',['split_factors_pit_v1','dividends_pit_v1','splits_vintages_v1']),
'store.sessions':('store','Trading sessions / calendar (XNYS)','massive',['us_equity_rth_sessions_v1','us_equity_session_phases_v1']),
'store.tradable':('store','Tradable / shortable / HTB list, dated','massive (Alpaca + IBKR captures)',['alpaca_assets_intraday_pit_v1','ibkr_shortable_vintages','htb5_ok_txt']),
'store.reference':('store','Ticker reference + details + CIK map + related','massive',['ticker_details_pit_v1','ticker_reference_us','cik_ticker_map','related_companies']),
'store.index_membership':('store','ETF / index constituents + holdings','massive',['levinv_etfs_pit','sp_index_constituents','spy_ivv_holdings_history']),
'store.short_borrow':('store','Short interest, short volume, FTD, Reg SHO, borrow rates','massive',['short_interest_pit_v1','iborrowdesk_daily_v1','reg_sho_threshold_vintages']),
'store.fundamentals':('store','Fundamentals as filed + float','massive',['fundamentals_pit_v1','sec_shares_float_pit']),
'store.xbrl_raw':('store','Raw XBRL facts (long, per tag)','massive',['sec_fsds_pit']),
'store.earnings_estimates':('store','Earnings, guidance, ratings, estimates, calendar (vintaged)','massive (Benzinga)',['benzinga_earnings_vintages_v1','benzinga_guidance_vintages_v1','benzinga_ratings_vintages_v1','benzinga_estimates_pit_v1','earnings_calendar_pit_v1']),
'store.news_history':('store','News headlines, first-seen (history of the mind/Benzinga stream)','massive',['benzinga_news_headlines_firstseen_v1']),
'store.filings_history':('store','SEC filings + insider + 8-K items (history of the mind EDGAR stream)','massive',['sec_filing_events_v2','sec_insider_nonderiv','sec_8k_live_v1','sec_form4_acceptance_v1','edgar_filing_2019_now_parquet']),
'store.options_ref':('store','Option contracts reference + chain snapshots + OCC volume','massive',['option_chain_snap_v1','occ_options_volume']),
'store.macro':('store','Macro, rates, yields, FX, econ + FOMC calendars (vintaged)','massive',['fred_md_vintages','treasury_curve','econ_release_calendar_v2_pit','fomc_calendar_v3_pit']),
'store.vol_indexes':('store','VIX, VIX3M, term structure (CBOE)','massive',['vix_daily_cboe','vix3m_daily_cboe','cboe_vix_term_structure']),
'store.factor_returns':('store','Published factor returns (FF5 + momentum)','massive',['ff5_mom_daily_v2']),
'store.crypto_ref':('store','Crypto funding, perps, issuance','massive',['crypto_perp_funding_history_v2']),
'store.alt':('store','Alt data: FDA, DoD contracts, congress trades, CPC degree days','massive',['openfda_drug_submissions','dod_contract_announcements_v2','congress_trades_v2','congress_ptr_public_v1','cpc_degree_day_forecasts']),
'store.weather_alerts':('store','NWS weather alerts / VTEC events','massive',['nws_alerts_live_v1','nws_vtec_events']),
'store.prediction_markets':('store','Prediction-market history (bellwether)','massive (from bellwether)',[]),
# SURFACES (qf-library computes; never a stored dataset)
'surface.bars':('surface','Bars from streams (time_1m/1d, dollar, volume, tick…)','qf-library',[]),
'surface.adjusted_bars':('surface','Adjusted bars / total returns (daily bars × corp actions)','qf-library',[]),
'surface.indicators':('surface','Indicators + signals on bars','qf-library',[]),
'surface.derived':('surface','Derived features now stored as datasets (spread, regime labels, borrow estimate, implied move, scores…)','qf-library',[]),
'venue':('venue','Venue: orders, positions, account, fills','Alpaca (execution only)',[]),
}

# mind -> massive remap (Ben #quantum-navigator 2026-12-08 17:59Z, a1e9e2f8): every mind event type
# massive has a vendor source for moves to massive, live and history. mind keeps its own analysis.
# type -> (node, massive live path on rest_proxy 24402 / replay door 24403, history store, gate receipt)
MIND_REMAP={
 'earnings_result':('store.earnings_estimates','/benzinga/v1/earnings','benzinga_earnings_vintages_v1','receipts_r0/gate_cf/benzinga_earnings_vintages_v1.tsv'),
 'earnings_push':('store.earnings_estimates','/benzinga/v1/earnings (date, date_status)','earnings_calendar_pit_v1','receipts_r0/generic_gate_stage-cf.tsv:earnings_calendar_pit_v1'),
 'guidance':('store.earnings_estimates','/benzinga/v1/guidance','benzinga_guidance_vintages_v1','receipts_r0/generic_gate_stage-cf.tsv:benzinga_guidance_vintages_v1'),
 'analyst_action':('store.earnings_estimates','/benzinga/v1/ratings (analyst-insights is 403 not entitled)','benzinga_ratings_vintages_v1','receipts_r0/generic_gate_stage-cf.tsv:benzinga_ratings_vintages_v1'),
 'insider_transaction':('store.filings_history','/stocks/filings/vX/form-4','sec_insider_nonderiv','receipts_r0/gate_cf/sec_insider_nonderiv.tsv'),
 'nt_filings':('store.filings_history','/stocks/filings/vX/index (form NT 10-K/NT 10-Q)','sec_nt_live_v1','receipts_r0/gate_cf/sec_nt_live_v1.tsv'),
 'equity_offering_or_issuance':('store.filings_history','/stocks/filings/vX/index (424B*, S-1, S-3, F-1) + /stocks/filings/8-K/vX/disclosures (capital_and_financing/equity_activity)','sec_filing_events_v2','receipts_r0/gate_cf/sec_filing_events_v2.tsv'),
 'filing_notice':('store.filings_history','/stocks/filings/vX/index','sec_filing_events_v2','receipts_r0/gate_cf/sec_filing_events_v2.tsv'),
 '_apis_sec_filing_events':('store.filings_history','/stocks/filings/vX/index','sec_filing_events_v2','receipts_r0/gate_cf/sec_filing_events_v2.tsv'),
}
# stay on mind: no vendor equivalent (mind's own extraction/analysis)
MIND_KEEP={'m_and_a','price_move','product_or_partnership','thesis_or_driver_claim','index_constituent_change','clinical_trial_result','_mind_earnings_factors'}
# untyped 'mind events' books: types declared by tradedesk from each book's code (tradedesk@a301a87db9
# projects/desk-manager/src/mind_event_types.json, pinned copy here). Empty types -> by its note.
DECL=json.load(open(D+'mind_event_types.json'))['books']
def decl_types(book):
    v=DECL.get(book)
    if v is None: return None
    if v['event_types']: return v['event_types']
    notes=' '.join(r.get('note','') for r in v['reads'])
    if 'apis sec-filing-events' in notes: return ['_apis_sec_filing_events']
    if 'earnings-factors' in notes: return ['_mind_earnings_factors']
    return []          # no mind read: dependency dropped
for r in rows:
    st=r['roles'].get('stream')
    if not st: continue
    new=[]
    for n,f in st:
        if n.lower()=='mind events':
            t=decl_types(r['book'])
            if t is None: new.append([n,f])
            else: new+= [['mind events:'+x,f] for x in t]
        else: new.append([n,f])
    r['roles']['stream']=new

def m(name, role):
    L=name.lower()
    if role=='venue': return 'venue','keep'
    if role=='surface':
        if re.match(r'(time_|dollar_|tick|volume|midprice|adapt|bvadapt|vol_brk|tape_ev|hawkes|g0_)',L): return 'surface.bars','keep'
        return 'surface.indicators','keep'
    if role=='stream':
        if L.startswith('mind events'):
            t=L.split(':',1)[1].strip() if ':' in L else ''
            if t in MIND_REMAP: return MIND_REMAP[t][0],'replace'
            return 'stream.mind_events','keep'
        if 'options' in L: return 'stream.us_options','keep'
        if 'crypto' in L: return 'stream.crypto','keep'
        if 'quotes' in L and 'trades' not in L: return 'stream.us_stock_quotes','keep'
        return 'stream.us_stock_trades','keep'
    if role=='outside':
        if 'mind edgar' in L: return 'store.filings_history','replace'
        if 'regime' in L: return 'surface.derived','replace'
        return 'surface.derived','replace'
    # stores
    rules=[
     (r'^(stock_day_aggs_unadj_pit_v1)$','store.daily_bars','keep'),
     (r'massive_rest_stock_quotes','stream.us_stock_quotes','replace'),
     (r'massive_rest_option_quotes|option_quotes_declared','stream.us_options','replace'),
     (r'stock_day_aggs_adj|total_returns','surface.adjusted_bars','replace'),
     (r'stock_day_aggs|stock day aggs|massive_rest_stock_aggs|stock_official_open_close','store.daily_bars','replace'),
     (r'stock minute aggs|stock_day_minutes|lane_crypto_minute|crypto day/minute|from_minutes|crypto_usd_1h','surface.bars','replace'),
     (r'adj|total_returns','surface.adjusted_bars','replace'),
     (r'split|dividend','store.corp_actions',None),
     (r'trading calendar|session','store.sessions','replace'),
     (r'tradable|shortable|htb','store.tradable',None),
     (r'borrow_est|borrow_proxy','surface.derived','replace'),
     (r'short_interest|short_volume|ftd|reg_sho|borrow|iborrow|finra_ats','store.short_borrow',None),
     (r'cik_ticker|ticker_ref|ticker ref|ticker_details|related_companies|stock_cs_tickers|historical_caps|ipos|exchange_listing','store.reference',None),
     (r'levinv|constituents|holdings|letf_shares|etf_dividends','store.index_membership',None),
     (r'fsds','store.xbrl_raw',None),
     (r'financials|fundamentals_pit|shares_float','store.fundamentals',None),
     (r'news','store.news_history',None),
     (r'earnings_data|earn_fly|implied_move|extended_hours_px|expected_move|insider_replay|ensemble_weights|regime_label|spread_daily|putflow|whale|cluster_contracts|persist_contracts|disagree|anomaly_contracts|tape_optflow|crowd_offbuy|macro42|breadth|alpaca_replay_costs|earnings_event_bars','surface.derived','replace'),
     (r'benzinga|earnings_calendar|av_transcript','store.earnings_estimates',None),
     (r'^sec_|edgar|form4|8k','store.filings_history',None),
     (r'option|occ_|opra|lane_options','store.options_ref',None),
     (r'vix|cboe|spx_daily','store.vol_indexes',None),
     (r'ff5|factor','store.factor_returns',None),
     (r'crypto|btc_issuance','store.crypto_ref',None),
     (r'fred|alfred|treasury|boc_|boe_|ecb_|bis_|jgb|fx_daily|econ_release|fomc|cleveland|spdr_nav','store.macro',None),
     (r'nws','store.weather_alerts',None),
     (r'openfda|dod_|congress|cpc_|transcript','store.alt',None),
    ]
    for pat,node,act in rules:
        if re.search(pat,L):
            if act is None:
                st=ids.get(name,{}).get('status')
                act='keep' if st=='indexed' else ('massive-fix' if st=='refused' else 'replace')
            return node,act
    return 'UNMAPPED','?'

# per input mapping
inp={}; unm=C.Counter()
for r in rows:
    for role,items in r['roles'].items():
        for n,flag in items:
            node,act=m(n,role)
            if flag and act=='keep': act='replace'
            st=ids.get(n,{}).get('status','') if role=='store' else ''
            inp[(role,n)]=(node,act,flag,st)
            if node=='UNMAPPED': unm[n]+=1
print('unmapped',unm.most_common(20),file=sys.stderr)

# node readiness: does massive have the backing indexed?
def node_ready(node):
    k=N[node][0]
    if k in('surface','venue'): return 'qf-library' if k=='surface' else 'venue'
    if k=='stream': return 'stream'
    b=N[node][3]
    if not b: return 'massive-add'
    sts=[ids.get(x,{}).get('status','absent') for x in b]
    return 'ready' if all(s=='indexed' for s in sts) else 'massive-fix'

def hist_from(node):
    b=N[node][3]; fs=[]
    for x in b:
        r=ids.get(x)
        if not r or r['status']!='indexed': continue
        fs.append((r['first_known_at'][:10], r['basis'], x))
    return fs
out=[]
for r in rows:
    need=C.defaultdict(list)
    for role,items in r['roles'].items():
        for n,flag in items:
            node,act,fl,st=inp[(role,n)]
            need[node].append({'raw':n,'act':act,'flag':fl})
    blockers=[nd for nd in need if nd!='UNMAPPED' and node_ready(nd) in('massive-fix','massive-add')]
    repl=sum(1 for v in need.values() for x in v if x['act']!='keep')
    out.append({'book':r['book'],'owner':r['owner'],'mode':r['mode'],'need':need,'blockers':blockers,'replace':repl})
json.dump({'nodes':{k:list(v)+[node_ready(k),hist_from(k)] for k,v in N.items()},'books':out,
           'inputs':[[ro,n,*v] for (ro,n),v in inp.items()]},open(D+'canon.json','w'))
tot=len(out)
clean=sum(1 for b in out if not b['replace'] and not b['blockers'])
print('books',tot,'already canonical+ready',clean,'need replacements',sum(1 for b in out if b['replace']),'blocked on massive',sum(1 for b in out if b['blockers']))
cnt=C.Counter(nd for b in out for nd in b['need'])
for k,v in N.items(): print(f"{cnt[k]:4} {node_ready(k):12} {k} {hist_from(k)}")
bl=C.Counter(nd for b in out for nd in b['blockers']); print('blockers',bl.most_common())
acts=C.Counter((v[0],v[1]) for v in inp.values() if v[1]!='keep')

# mind remap report
mv=C.Counter(); keep=C.Counter(); untyped=set(); movebooks=C.defaultdict(set)
for r in rows:
    for n,_ in r['roles'].get('stream',[]):
        L=n.lower()
        if not L.startswith('mind events'): continue
        t=L.split(':',1)[1].strip() if ':' in L else ''
        if t in MIND_REMAP: mv[t]+=1; movebooks[t].add(r['book'])
        elif t: keep[t]+=1
        else: untyped.add(r['book'])
    for n,_ in r['roles'].get('outside',[]):
        if 'mind edgar' in n.lower(): movebooks['edgar_export'].add(r['book'])
allmove=set().union(*movebooks.values()) if movebooks else set()
print('MIND REMAP')
for t,(nd,live,hs,g) in MIND_REMAP.items(): print(f"  {t:20} books {len(movebooks[t]):3}  {nd}  live {live}  history {hs}  gate {g}")
print(f"  {'edgar_export':20} books {len(movebooks['edgar_export']):3}  store.filings_history  history edgar_filing_lane")
print('  stay on mind:',dict(keep),' untyped mind events books',len(untyped))
print('  books moving off mind (any type):',len(allmove))
json.dump({'remap':{t:{'node':v[0],'live':v[1],'history':v[2],'gate':v[3],'books':sorted(movebooks[t])} for t,v in MIND_REMAP.items()},
           'edgar_export_books':sorted(movebooks['edgar_export']),'stay_on_mind':dict(keep),'untyped_books':sorted(untyped),'books_moving':len(allmove)},
          open(D+'mind_remap.json','w'),indent=1)
