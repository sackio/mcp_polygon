#!/usr/bin/env python3
"""Cboe VX futures daily per-contract history 2004-03-26..2012-12-31 (pre-2013 extension of cboe_vix_term_structure).
Source: Cboe CFE archive CSVs cdn.cboe.com/resources/futures/archive/volume-and-price/CFE_<M><YY>_VX.csv (monthlies only).
Output: data/refdata/cboe_vx_history_pre2013.parquet (frozen; one-off). Last line starts 'vx'."""
import io,os,requests,pandas as pd
O=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata','cboe_vx_history_pre2013.parquet')
U='https://cdn.cboe.com/resources/futures/archive/volume-and-price/CFE_{}{:02d}_VX.csv';H={'User-Agent':'Mozilla/5.0 research-script'}
M='FGHJKMNQUVXZ';out=[];miss=[]
for y in range(4,14):
    for i,m in enumerate(M):
        r=requests.get(U.format(m,y),headers=H,timeout=60)
        if r.status_code!=200: miss.append(m+'%02d'%y);continue
        L=r.text.splitlines();L=L[next(k for k,l in enumerate(L) if l.startswith('Trade Date')):];d=pd.read_csv(io.StringIO('\n'.join(l.rstrip(',') for l in L)));d.columns=[c.strip() for c in d.columns]
        d['date']=pd.to_datetime(d['Trade Date'],format='mixed');d['contract']=f'VX{m}{y:02d}';d['contract_month']=pd.Timestamp(2000+y,i+1,1)
        out.append(d)
d=pd.concat(out,ignore_index=True).rename(columns={'Open':'open','High':'high','Low':'low','Close':'close','Settle':'settle','Change':'change','Total Volume':'volume','EFP':'efp','Open Interest':'open_interest'})
d=d[['date','contract','contract_month','open','high','low','close','settle','change','volume','efp','open_interest']]
for c in ('open','high','low','close','settle','change'): d[c]=pd.to_numeric(d[c],errors='coerce')
d=d[d.settle>0]  # pre-listing placeholder rows are all zeros
d['expiration']=d.groupby('contract').date.transform('max')  # last trade/settle row = final settlement date
d['scale']=(d.date<'2007-03-26').map({True:10.0,False:1.0})   # pre-2007-03-26 VX quoted at 10x VIX (VBI)
d['settle_vix_pts']=d.settle/d.scale
d=d[d.date<='2012-12-31'].sort_values(['date','expiration']).reset_index(drop=True)
d['available_at']=(d.date+pd.Timedelta(days=1,hours=8,minutes=35)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')  # same rule as vx_futures_daily_pit_v1: Cboe posts a day's file 01:06-03:20 ET the next day (quantum-reviewer 8fc0db50)
d.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O)
print('vx',len(d),d.contract.nunique(),d.date.min().date(),d.date.max().date(),'missing',miss)
