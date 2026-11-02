#!/usr/bin/env python3
"""Daily Hyperliquid snapshots (keyless): leaderboard, vault list + top-vault details, top-500 wallet positions + fills.
Output: data/refdata/hyperliquid_{leaderboard,vaults,vault_details,wallet_positions,wallet_fills}/YYYY-MM-DD.parquet
(one file per UTC capture day, never rewritten; available_at = capture time UTC, EXACT).
Run: python3 hyperliquid_snapshots.py [all|leaderboard|vaults|wallets]   (last line starts 'hl')"""
import sys,os,json,time,datetime as dt,requests,pandas as pd
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..');O=os.path.join(R,'refdata');S=os.path.join(R,'..','.cache','hl_state.json')
H={'User-Agent':'research-script'};INFO='https://api.hyperliquid.xyz/info'
now=dt.datetime.now(dt.timezone.utc);day=now.strftime('%Y-%m-%d');cap=pd.Timestamp(now)
def info(b,tries=4):
    for i in range(tries):
        try:
            r=requests.post(INFO,json=b,timeout=30)
            if r.status_code==200: return r.json()
            time.sleep(2+4*i)
        except Exception: time.sleep(2+4*i)
    return None
def w(name,df):
    d=os.path.join(O,name);os.makedirs(d,exist_ok=True);p=os.path.join(d,day+'.parquet')
    if os.path.exists(p): return 'exists'
    df['captured_at']=cap;df['available_at']=cap;df.to_parquet(p+'.tmp',index=False);os.replace(p+'.tmp',p);return len(df)
def f(x):
    try: return float(x)
    except Exception: return None
def get(u):
    r=requests.get(u,headers=H,timeout=180);r.raise_for_status();return r.json()
def leaderboard():
    rows=get('https://stats-data.hyperliquid.xyz/Mainnet/leaderboard')['leaderboardRows'];o=[]
    for r in rows:
        d={'address':r['ethAddress'],'account_value':f(r['accountValue']),'display_name':r.get('displayName')}
        for k,v in r['windowPerformances']:
            for m in ('pnl','roi','vlm'): d[k+'_'+m]=f(v.get(m))
        o.append(d)
    return rows,w('hyperliquid_leaderboard',pd.DataFrame(o))
def vaults():
    vs=get('https://stats-data.hyperliquid.xyz/Mainnet/vaults');o=[]
    for v in vs:
        s=v['summary'];a=dict(s.get('relationship') or {})
        o.append({'vault':s['vaultAddress'],'name':s.get('name'),'leader':s.get('leader'),'tvl':f(s.get('tvl')),'is_closed':s.get('isClosed'),'create_ms':s.get('createTimeMillis'),'apr':v.get('apr'),'rel_type':a.get('type'),'allTime_pnl_last':f((dict(v['pnls']).get('allTime') or [None])[-1])})
    df=pd.DataFrame(o);n=w('hyperliquid_vaults',df);top=df[df.is_closed!=True].nlargest(200,'tvl').vault.tolist();d=[]
    for a in top:
        j=info({'type':'vaultDetails','vaultAddress':a})
        if not j: continue
        d.append({'vault':a,'name':j.get('name'),'leader':j.get('leader'),'apr':j.get('apr'),'n_followers':len(j.get('followers') or []),'leader_fraction':j.get('leaderFraction'),'leader_commission':j.get('leaderCommission'),'max_distributable':j.get('maxDistributable'),'max_withdrawable':j.get('maxWithdrawable'),'allow_deposits':j.get('allowDeposits'),'is_closed':j.get('isClosed'),'followers_json':json.dumps(j.get('followers') or [])})
        time.sleep(0.3)
    return n,w('hyperliquid_vault_details',pd.DataFrame(d)) if d else 0
def wallets(rows):
    top=sorted(rows,key=lambda r:-(f(r['accountValue']) or 0))[:500]
    st=json.load(open(S)) if os.path.exists(S) else {};last=st.get('fills_end_ms',int((now-dt.timedelta(hours=26)).timestamp()*1000));end=int(now.timestamp()*1000)
    P=[];F=[];bad=0
    for r in top:
        a=r['ethAddress'];c=info({'type':'clearinghouseState','user':a})
        if c is None: bad+=1
        else:
            m=c.get('marginSummary',{});P.append({'address':a,'coin':None,'account_value':f(m.get('accountValue')),'total_ntl_pos':f(m.get('totalNtlPos')),'margin_used':f(m.get('totalMarginUsed')),'withdrawable':f(c.get('withdrawable'))})
            for ap in c.get('assetPositions',[]):
                p=ap['position'];P.append({'address':a,'coin':p['coin'],'szi':f(p['szi']),'entry_px':f(p.get('entryPx')),'position_value':f(p.get('positionValue')),'unrealized_pnl':f(p.get('unrealizedPnl')),'leverage':(p.get('leverage') or {}).get('value'),'leverage_type':(p.get('leverage') or {}).get('type'),'liquidation_px':f(p.get('liquidationPx')),'margin_used':f(p.get('marginUsed')),'roe':f(p.get('returnOnEquity')),'cum_funding_all':f((p.get('cumFunding') or {}).get('allTime'))})
        fl=info({'type':'userFillsByTime','user':a,'startTime':last,'endTime':end})
        if fl is None: bad+=1
        else:
            for x in fl: F.append({'address':a,'time_ms':x['time'],'coin':x['coin'],'side':x['side'],'px':f(x['px']),'sz':f(x['sz']),'dir':x.get('dir'),'closed_pnl':f(x.get('closedPnl')),'fee':f(x.get('fee')),'fee_token':x.get('feeToken'),'crossed':x.get('crossed'),'oid':x.get('oid'),'tid':x.get('tid'),'start_position':f(x.get('startPosition'))})
            if len(fl)>=2000: bad+=1  # truncated window for this wallet (cap 2000)
        time.sleep(0.9)
    n=(w('hyperliquid_wallet_positions',pd.DataFrame(P)),w('hyperliquid_wallet_fills',pd.DataFrame(F)) if F else 0)
    if bad<50:
        os.makedirs(os.path.dirname(S),exist_ok=True);json.dump({'fills_end_ms':end},open(S,'w'))
    return n,bad
mode=sys.argv[1] if len(sys.argv)>1 else 'all';out=[]
rows=None
if mode in('all','leaderboard','wallets'): rows,n=leaderboard();out.append(('leaderboard',n))
if mode in('all','vaults'): out.append(('vaults',vaults()))
if mode in('all','wallets'): out.append(('wallets',wallets(rows)))
print('hl',day,out)
