#!/usr/bin/env python3
"""IBKR public shortable-stock file (ftp2.interactivebrokers.com usa.txt, anonymous user 'shortstock') -> refdata/ibkr_shortable_vintages.parquet.
One row per (snapshot, symbol): available_at (file #BOF stamp, America/New_York), sym, name, con (IB conid), isin, figi, rebate_rate, fee_rate (annual %),
available (shares; '>10000000' -> 10000001 with available_capped=True; 'NA' -> null), captured_at. Appends only when the #BOF stamp is new.
Requested by thread-tradedesk-20 (tradedesk.short), 2026-10-23. ftp3/ftp.interactivebrokers.com do not answer (network seat, 2026-10-23): use ftp2."""
import io,os,subprocess,hashlib,pandas as pd
P=os.environ.get('IBKR_OUT','/mnt/nas/data/code/forks/mcp_polygon/data/refdata/ibkr_shortable_vintages.parquet')   # k8s redundant capture writes elsewhere (quantum-lab 11-08)
t=subprocess.run(['curl','-s','--ftp-pasv','--max-time','120','-u','shortstock:','ftp://ftp2.interactivebrokers.com/usa.txt'],capture_output=True,check=True).stdout.decode('latin-1')
L=t.splitlines();assert L[0].startswith('#BOF|') and L[-1].startswith('#EOF|'),L[:1]+L[-1:]
_,d,h=L[0].split('|')[:3];at=pd.Timestamp(d.replace('.','-')+' '+h).tz_localize('America/New_York')
df=pd.read_csv(io.StringIO('\n'.join([L[1].lstrip('#')]+L[2:-1])),sep='|',dtype=str,keep_default_na=False).iloc[:,:9]
df.columns=['sym','cur','name','con','isin','rebate_rate','fee_rate','available','figi'];assert len(df)==int(L[-1].split('|')[1]),(len(df),L[-1])
df['available_capped']=df.available.str.startswith('>')
df['available']=pd.to_numeric(df.available.str.replace('>10000000','10000001',regex=False),errors='coerce').astype('Int64')
for c in ('rebate_rate','fee_rate'):df[c]=pd.to_numeric(df[c],errors='coerce')
df.insert(0,'available_at',at);df['captured_at']=pd.Timestamp.now(tz='UTC')
if 'IBKR_OUT' in os.environ:df['raw_sha256']=hashlib.sha256(t.encode('latin-1')).hexdigest()   # alt copy only; primary schema unchanged
if os.path.exists(P):
    old=pd.read_parquet(P)
    if (old.available_at==at).any() or ('raw_sha256' in df and 'raw_sha256' in old and (old.raw_sha256==df.raw_sha256.iloc[0]).any()):print('ibkr_shortable unchanged',at,len(old));raise SystemExit
    df=pd.concat([old,df],ignore_index=True)
df.to_parquet(P+'.part',index=False);os.replace(P+'.part',P)
print('ibkr_shortable snapshot',at,'rows',int((df.available_at==at).sum()),'total',len(df))
