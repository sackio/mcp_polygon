"""sec_8k_item103: every 8-K / 8-K/A carrying Item 1.03 (Bankruptcy or Receivership: Chapter 11/7 petition, receiver appointed,
plan confirmed) -> refdata/sec_8k_item103_v1.parquet. SEC-registrant (listed/reporting) debtors only; the CourtListener pull is the all-debtor path.
Source: the sfe-edgar-backfill stage refdata/_stage/sfe/8-K/*.jsonl (2022-01+, extends as the k8s backfill walks back).
available_at = acceptanceDateTime (EDGAR publishes on acceptance; issuers must file within 4 business days of the petition/order).
Cols: accession, form, cik, company, tickers, acceptance (UTC), filed_date, items, other_items (items besides 1.03/9.01), sic, url.
Rerun to pick up newly staged weeks (full rebuild, ~1 min)."""
import os,json,glob,pandas as pd
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata')+'/';O=R+'sec_8k_item103_v2.parquet'  # v2 2026-10-31: ET wall-clock acceptance (apis DST offset bug)
rows=[]
for f in sorted(glob.glob(R+'_stage/sfe/8-K/*.jsonl')):
    for l in open(f):
        try:r=json.loads(l)
        except Exception:continue   # torn last line of a killed week
        it=r.get('items') or []
        if '1.03' not in it:continue
        rows.append(dict(accession=r['accessionNumber'],form=r['form'],cik=int(r['cik']),company=r['company'],tickers=','.join(r.get('tickers') or []),
            acceptance=pd.Timestamp((r.get('acceptanceDateTime') or '')[:19] or None).tz_localize('America/New_York').tz_convert('UTC') if r.get('acceptanceDateTime') else pd.NaT,filed_date=r['filedDate'],items=';'.join(it),
            other_items=';'.join(i for i in it if i not in('1.03','9.01')),sic=r.get('sic') or '',url=r['url']))
d=pd.DataFrame(rows).drop_duplicates('accession').sort_values('acceptance').reset_index(drop=True);d['available_at']=d.acceptance
d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print('item103',len(d),d.acceptance.min(),d.acceptance.max())
