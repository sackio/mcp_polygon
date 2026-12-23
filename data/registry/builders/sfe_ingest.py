"""Ingest k8s-Job backfill JSON lines (refdata/_stage/sfe/<group>/*.jsonl) into refdata/sec_filing_events.parquet.
Usage: python3 sfe_ingest.py [group ...]   (default: every group dir). Same columns as sec_filing_events.py: lists joined with ';',
available_at = _apis_util.edgar_release, captured_at = ingest time. Dedupe (accession, form); rows already in the parquet from the nightly gateway pull win.
Re-runnable. Skips *.part. Prints rows per group and min/max filedDate per form."""
import os,sys,glob,json,pandas as pd
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)));from _apis_util import edgar_utc,edgar_release,check_release
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';P=R+'sec_filing_events_v2.parquet';S=R+'_stage/sfe/'  # v2 2026-10-31: acceptance re-localized from the ET wall clock (apis DST offset bug); v1 frozen
grp=sys.argv[1:] or sorted(os.listdir(S));rows=[]
for g in grp:
    n=0
    for f in sorted(glob.glob(S+g+'/*.jsonl')):
        for l in open(f):
            if l.startswith('{'):rows.append(json.loads(l));n+=1
    print(g,n)
d=pd.DataFrame(rows)
if len(d):
    for c in('tickers','otherParties','items','itemDescriptions','fileNumbers'):
        if c in d:d[c]=d[c].map(lambda v:';'.join(map(str,v)) if isinstance(v,list) else v)
    d['acceptanceDateTime']=edgar_utc(d.acceptanceDateTime)
    d['filedDate']=pd.to_datetime(d.filedDate);d['captured_at']=pd.Timestamp.now('UTC');d=d.rename(columns={'accessionNumber':'accession'})
    old=pd.read_parquet(P) if os.path.exists(P) else None
    out=pd.concat([d,old],ignore_index=True) if old is not None else d
    out=out.drop_duplicates(['accession','form'],keep='last');out['available_at']=edgar_release(out.acceptanceDateTime,out.filedDate);check_release(out,'available_at','acceptanceDateTime',P)
    out=out.sort_values(['available_at','accession']).reset_index(drop=True)
    out.to_parquet(P+'.part',index=False);os.replace(P+'.part',P)
    print('rows',len(out));print(out.groupby('form').filedDate.agg(['min','max','count']).sort_values('count',ascending=False).head(15).to_string())
