import re,sys,shutil,types,duckdb,pandas as pd
s=open('/mnt/nas/data/code/forks/mcp_polygon/data/registry/builders/sec_insider_edgar_tail.py').read()
assert s.rstrip().endswith('\nmain()'); s=s.rstrip()[:-len('main()')]
O='/tmp/claude-1000/insl_t.parquet'; shutil.copy('/tmp/claude-1000/insline.parquet',O); s=s.replace("/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_insider_nonderiv.parquet",O)
m=types.ModuleType('t'); exec(compile(s,'t','exec'),m.__dict__)
lot=lambda sh,ti='Common',z='':f'<nonDerivativeTransaction><securityTitle><value>{ti}</value></securityTitle><transactionDate><value>2026-12-22{z}</value></transactionDate><transactionCoding><transactionCode>S</transactionCode></transactionCoding><transactionAmounts><transactionShares><value>{sh}</value></transactionShares><transactionPricePerShare><value>10</value></transactionPricePerShare><transactionAcquiredDisposedCode><value>D</value></transactionAcquiredDisposedCode></transactionAmounts></nonDerivativeTransaction>'
doc=lambda lots:'CONFORMED SUBMISSION TYPE: 4\n<ownershipDocument><periodOfReport>2026-12-22</periodOfReport><issuer><issuerCik>1</issuerCik><issuerTradingSymbol>ZZ</issuerTradingSymbol></issuer><reportingOwner><reportingOwnerId><rptOwnerCik>2</rptOwnerCik><rptOwnerName>N</rptOwnerName></reportingOwnerId></reportingOwner><nonDerivativeTable>'+''.join(lots)+'</nonDerivativeTable></ownershipDocument>'
c=duckdb.connect(); q=lambda x:c.execute(x).fetchall()
start=pd.Timestamp('2026-12-21'); old=q(f"select accession from '{O}' where filed='2026-11-05' and src='edgar' limit 1")[0][0]
days={'20261221':['T-1'],'20261222':['T-1','T-2',old],'20261223':['T-2']}   # T-1 and T-2 listed twice, `old` stored earlier and listed again
D={'T-1':doc([lot(5),lot(5),lot(7)]),'T-2':doc([lot(9,z='-05:00')]).replace('<periodOfReport>2026-12-22','<periodOfReport>2026-12-22-05:00'),old:doc([lot(1)])}
def get(u):
    if 'daily-index' in u:
        d=u[-12:-4]; return '\n'.join(f'4   X  1  {d}  edgar/data/1/{a}.txt' for a in days.get(d,[])) or None
    return D[u.rsplit('/',1)[1][:-4]]
m.get=get; sys.argv=['x']; b=q(f"select count(*) from '{O}'")[0][0]; ob=q(f"select count(*),sum(shares) from '{O}' where accession='{old}'")
m.main(); print(q(f"select accession,filed::date,line_no,shares,trans_date::date,period_of_report::date from '{O}' where accession like 'T-%' order by 1,3")); print('old filing unchanged',ob==q(f"select count(*),sum(shares) from '{O}' where accession='{old}'"))
print('rows before/after',b,q(f"select count(*),count(distinct (accession,line_no)) from '{O}'"))
