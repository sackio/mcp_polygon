#!/usr/bin/env python3
"""sec_8k_item101_v2 = sec_8k_item101_v1 + item101_text: ONLY the Item 1.01 section, from its heading to the next 'Item N.NN' heading
(thread-tradedesk-10 11-08: items_text spans every section, so regex hits landed in other items' boilerplate). Headings are matched at a line start
(case-insensitive; 'Item 1.01Entry', 'Item.\n1.01', NBSP and odd spacing allowed). Where no line-start 1.01 heading exists, falls back to the first
inline 'Item 1.01' mention. '' when items_text is empty or carries no 1.01 heading. Other columns unchanged. Usage: sec_8k_item101_v2.py"""
import re,os,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';O=R+'sec_8k_item101_v2.parquet'
H=r'item[\s .:]*\d{1,2}[\s ]*\.[\s ]*\d{2}(?!\d)'
LINE=re.compile(r'(?im)^[\s \W]*'+H)
S=re.compile(r'(?im)^[\s \W]*item[\s .:]*0?1[\s ]*\.[\s ]*01(?!\d)');SI=re.compile(r'(?i)\bitem[\s .:]*0?1[\s ]*\.[\s ]*01(?!\d)')
def cut(t):
    if not t:return '',''
    m=S.search(t);how='line'
    if not m:
        m=SI.search(t);how='inline'
        if not m:return '','none'
    n=LINE.search(t,m.end())
    return t[m.start():n.start() if n else len(t)].strip(),how
d=pd.read_parquet(R+'sec_8k_item101_v1.parquet')
x=d.items_text.map(cut);d['item101_text']=[a for a,_ in x];how=pd.Series([b for _,b in x])
d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
L=d.item101_text.str.len()
print('item101_v2',len(d),'nonempty',round((L>0).mean(),4),'how',how.value_counts().to_dict(),'len p10/50/90',L[L>0].quantile([.1,.5,.9]).round().tolist(),'whole-text share',round((L[L>0]/d.items_text.str.len()[L>0]).median(),3))
