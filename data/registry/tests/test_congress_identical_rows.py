"""Identical rows of one filing stay separate trades; the first keeps its old h and trade_id; a rerun adds nothing. BUILDERS=<dir> to test a staged copy."""
import os,re,sys,tempfile
import pandas as pd
B=os.environ.get('BUILDERS') or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),'builders')
sys.path.insert(0,B); import _apis_util as U
SRC=open(os.path.join(B,'congress_trades.py')).read()
def hist():
    a=SRC.index('import hashlib\nimport pandas as pd\n_TC='); b=SRC.index("_t=history(_t,"); ns={}; exec(SRC[a:b],ns); return ns
def pull(rows):
    ns={'pd':pd,'rows':rows}; exec(next(l for l in SRC.split('\n') if l.startswith('x=pd.DataFrame(rows)')),ns); return ns['x']
def row(**k): return dict(dict(recordType='trade',filingId='F1',filedDate='2026-12-28',ticker='AAPL',amount='$1',owner=None),**k)
def test_identical_rows():
    h=hist(); raw=[row(),row(),row(ticker='MSFT'),row(),row(recordType='filing'),row(recordType='filing')]
    x=pull(raw); assert len(x)==5
    tr=x[x.recordType=='trade']; f=tempfile.mkdtemp()+'/t.parquet'
    old=tempfile.mkdtemp()+'/o.parquet'; U.merge(old,pd.DataFrame(raw)[lambda d:d.recordType=='trade'].drop_duplicates(),False)
    U.merge(f,tr,False,copy='_copy'); a=pd.read_parquet(f); o=pd.read_parquet(old)
    assert '_copy' not in a and len(a)==4 and set(o.h)<=set(a.h) and sorted(re.findall(r'-\d+',' '.join(a.h)))==['-2','-3']
    U.merge(old,tr,False,copy='_copy'); m=pd.read_parquet(old); assert len(m)==4 and set(m.h)==set(a.h)     # rows already held stay, only copies come in
    assert U.merge(f,tr,False,copy='_copy')==4
    a['available_at']=a.captured_at+pd.Timedelta(minutes=2); a['public_at']=a.available_at
    for c in h['_TC']:
        if c not in a: a[c]=None
    pub=pd.DataFrame({'filingId':['F1'],'rule_at':[pd.Timestamp('2026-12-28',tz='UTC')],'pdf_last_modified':[None]})
    t=h['history'](a,pub); first=h['history'](a[~a.h.str.contains('-')],pub)
    assert len(t)==4 and t.trade_id.is_unique and set(first.trade_id)<=set(t.trade_id) and sorted(re.findall(r'-\d+',' '.join(t.trade_id)))==['-2','-3']
