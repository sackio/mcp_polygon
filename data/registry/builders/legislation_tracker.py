"""US Congress bills via apis us-legislation-tracker -> refdata/legislation_snapshots.parquet (append-only).
Upstream returns max 200 bills per call (newest updated first); this pulls the default window plus one call per CRS policyArea (32) with updatedSince (first run 2025-01-03, then last 10 days), so the first run is a BACKFILL of the up-to-200 most recent bills per policyArea in the 119th Congress, carrying CURRENT status (not as-of) with captured_at=2026-10-15; true as-of history only from first capture. One row per (billId, latestActionDate, status, latestAction) = each observed state change, with captured_at.
Cols: billId, congress, billType, number, title, introducedDate, originChamber, status, sponsor, sponsorParty, sponsorState, cosponsorsCount, committees(;), policyArea, subjects(;),
latestActionDate, latestAction, actionsCount, laws, summary, updateDate, url, available_at (latestActionDate 23:59 ET, INFERRED; the action may be known earlier, the date has no time), captured_at.
No ticker tagging (source has no company field) - tag by policyArea/subjects yourself. Auth header read in place from apis .env.secret."""
import os,re,requests,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
S=open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()
K=re.search(r'=\s*(\S+)',S).group(1) if '=' in S else S.strip()
H={'X-RapidAPI-Proxy-Secret':K,'Content-Type':'application/json'}
import time
PA=['Agriculture and Food','Animals','Armed Forces and National Security','Arts, Culture, Religion','Civil Rights and Liberties, Minority Issues','Commerce','Congress','Crime and Law Enforcement','Economics and Public Finance','Education','Emergency Management','Energy','Environmental Protection','Families','Finance and Financial Sector','Foreign Trade and International Finance','Government Operations and Politics','Health','Housing and Community Development','Immigration','International Affairs','Labor and Employment','Law','Native Americans','Public Lands and Natural Resources','Science, Technology, Communications','Social Sciences and History','Social Welfare','Sports and Recreation','Taxation','Transportation and Public Works','Water Resources Development']
P=R+'legislation_snapshots.parquet'
since='2025-01-03' if not os.path.exists(P) else str((pd.Timestamp.today()-pd.Timedelta(days=10)).date())
def pull(b):
    for k in range(3):
        try:
            r=requests.post('http://192.168.1.168:8091/us-legislation-tracker/run',headers=H,json=b,timeout=280)
            if r.status_code==200:return r.json().get('items',[])
        except Exception:pass
        time.sleep(4*(k+1))
    return []
items=pull({'updatedSince':since})
for pa in PA:items+=pull({'updatedSince':since,'policyArea':pa})
d=pd.DataFrame(items).drop_duplicates(['billId','latestActionDate','status','latestAction'])
for c in('committees','subjects'):d[c]=d[c].map(lambda v:';'.join(map(str,v)) if isinstance(v,list) else v)
for c in('laws','committeeReports'):
    if c in d:d[c]=d[c].map(lambda v:None if v is None else str(v))
d=d.drop(columns=[c for c in('committeeReports','cboCostEstimates') if c in d])
for c in('introducedDate','latestActionDate','updateDate'):d[c]=pd.to_datetime(d[c],errors='coerce')
d['available_at']=(d.latestActionDate+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
d['captured_at']=pd.Timestamp.now('UTC');k=['billId','latestActionDate','status','latestAction']
if os.path.exists(P):
    o=pd.read_parquet(P);d=d[~d.set_index(k).index.isin(o.set_index(k).index)];d=pd.concat([o,d],ignore_index=True)
d.to_parquet(P+'.part',index=False);os.replace(P+'.part',P);print(len(d),d.billId.nunique(),d.latestActionDate.max().date())
