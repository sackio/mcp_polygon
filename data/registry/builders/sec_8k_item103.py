"""sec_8k_item103: every 8-K / 8-K/A carrying Item 1.03 (Bankruptcy or Receivership: Chapter 11/7 petition, receiver appointed,
plan confirmed) -> refdata/sec_8k_item103_v1.parquet. SEC-registrant (listed/reporting) debtors only; the CourtListener pull is the all-debtor path.
Source (11-13): refdata/sec_filing_events_v2.parquet (8-K/8-K/A), which the daily regen keeps current; it is a superset of the old source,
the sfe-edgar-backfill stage refdata/_stage/sfe/8-K, which only gains COMPLETED backfill weeks and stalled at 10-29 (quantum-navigator 11-13).
available_at = when a live reader can have the filing (_apis_util.edgar_release: acceptance + 5 min; 06:10 ET on the filing date if EDGAR held it overnight; navigator a3d5a408 2026-12-23). Issuers must file within 4 business days of the petition/order.
Cols: accession, form, cik, company, tickers, acceptance (UTC), filed_date, items, other_items (items besides 1.03/9.01), sic, url.
Rerun to pick up newly staged weeks (full rebuild, ~1 min)."""
import os,sys,pandas as pd;sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)));from _apis_util import edgar_release,check_release
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata')+'/';O=R+'sec_8k_item103_v2.parquet'  # v2 2026-10-31: ET wall-clock acceptance (apis DST offset bug)
e=pd.read_parquet(R+'sec_filing_events_v2.parquet',columns=['accession','form','cik','company','tickers','acceptanceDateTime','filedDate','items','sic','url'])
e=e[e.form.isin(['8-K','8-K/A'])&e['items'].fillna('').str.contains(r'(?:^|;)1\.03(?:;|$)')]
d=pd.DataFrame(dict(accession=e.accession,form=e.form,cik=e.cik.astype('int64'),company=e.company,tickers=e.tickers.fillna('').str.replace(';',','),
    acceptance=e.acceptanceDateTime,filed_date=e.filedDate.dt.strftime('%Y-%m-%d'),items=e['items'],
    other_items=e['items'].map(lambda v:';'.join(i for i in v.split(';') if i not in('1.03','9.01'))),sic=e.sic.fillna('').astype(str),url=e.url))
d=d.drop_duplicates('accession').sort_values('acceptance').reset_index(drop=True);d['available_at']=edgar_release(d.acceptance,d.filed_date);check_release(d,'available_at','acceptance','sec_8k_item103')
d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print('item103',len(d),d.acceptance.min(),d.acceptance.max())
