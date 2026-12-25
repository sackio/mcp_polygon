import re,pandas as pd
s=open('/mnt/nas/data/code/forks/mcp_polygon/data/registry/builders/sec_insider_trades.py').read(); f=re.search(r"def other_order.*?return bad\n",s,re.S).group(0); exec(f)
D=lambda r,**k:pd.DataFrame(r,columns=['accession','line_no','shares','price','code']).assign(**k)
old=D([('A',1,1.,2.,'S'),('A',2,3.,None,'S'),('B',1,1.,2.,'S'),('B',2,3.,2.,'S'),('C',1,1.,1.,'P')],src='edgar')
new=D([('A',1,1.,2.,'S'),('A',2,3.,None,'S'),('B',1,3.,2.,'S'),('B',2,1.,2.,'S'),('C',1,1.,1.,'P'),('C',2,1.,1.,'P'),('D',1,1.,1.,'P')])
assert other_order(old,new)=={'B','C'}; print('ok')
