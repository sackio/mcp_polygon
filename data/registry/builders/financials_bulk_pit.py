"""financials_bulk_v1 -> financials_bulk_v1_pit.parquet (+ financials_bulk_v1_gaps.parquet). Same rows/values as financials_bulk_v1; adds FIRST-filing point-in-time stamp.
Vendor filing_date* (all three) = latest filing containing the period (next year's comparative), NOT PIT. Here: pit_filing_date = earliest original 10-Q (non-Q4 quarterly) or 10-K (annual and fiscal_quarter==4 quarterly)
filed by that cik after period_end within a window (10-Q <=80d, 10-K <=130d), from sec_filings_index_2010. Amendments (/A) excluded. available_at = pit_filing_date 23:59 America/New_York (INFERRED: index has no acceptance time).
pit_match=False -> no filing found in window (available_at NaT, DO NOT use the vendor date). pit_lag_days = pit_filing_date - period_end.
INFERRED match: the SEC index has no period-of-report, so the filing is chosen by form+window, not by accession-level link. Late filers beyond the window and 10-KT/10-QT are unmatched.
gaps table: original 10-Q/10-K filings (2010+) of ciks in financials_bulk_v1 that no vendor row matched = periods the vendor is missing (e.g. ORCL after 2025-11-30)."""
import pandas as pd,pyarrow.dataset as ds,os
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
f=pd.read_parquet(R+'financials_bulk_v1.parquet')
s=ds.dataset(R+'sec_filings_index_2010.parquet').to_table(columns=['cik','form_type','filing_date','accession_number','ticker'],filter=ds.field('form_type').isin(['10-Q','10-K','10-K405','10-KSB'])).to_pandas()
s['fd']=pd.to_datetime(s.filing_date,errors='coerce');s=s.dropna(subset=['fd'])
s['grp']=s.form_type.map(lambda x:'Q' if x=='10-Q' else 'K')
s['cik']=s.cik.astype(str).str.lstrip('0');f['cik_n']=f.cik.astype(str).str.lstrip('0')
f['pe']=pd.to_datetime(f.period_end);f['_i']=range(len(f))
f['grp']=['K' if (t=='annual' or q==4) else 'Q' for t,q in zip(f.timeframe,f.fiscal_quarter)]
tol={'Q':pd.Timedelta(days=80),'K':pd.Timedelta(days=130)}
parts=[]
for g in('Q','K'):
    a=f[f.grp==g].sort_values('pe');b=s[s.grp==g].sort_values('fd')
    b=b.assign(pe_key=b.fd,acc=b.accession_number)
    m=pd.merge_asof(a.assign(key=a.pe+pd.Timedelta(days=1)),b[['cik','pe_key','fd','acc']].rename(columns={'cik':'cik_n'}),left_on='key',right_on='pe_key',by='cik_n',direction='forward',tolerance=tol[g])
    parts.append(m[['_i','fd','acc']])
m=pd.concat(parts).set_index('_i').sort_index()
f['pit_filing_date']=m.fd.values;f['pit_accession']=m.acc.values
f['pit_match']=f.pit_filing_date.notna();f['pit_lag_days']=(f.pit_filing_date-f.pe).dt.days
f['available_at']=(f.pit_filing_date+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
out=f.drop(columns=['cik_n','pe','_i','grp'])
out.to_parquet(R+'financials_bulk_v1_pit.parquet.tmp',index=False);os.replace(R+'financials_bulk_v1_pit.parquet.tmp',R+'financials_bulk_v1_pit.parquet')
used=set(out.pit_accession.dropna());ck=set(f.cik_n)
g=s[s.cik.isin(ck)&(s.fd>='2010-01-01')&~s.accession_number.isin(used)][['cik','ticker','form_type','filing_date','accession_number']]
g.to_parquet(R+'financials_bulk_v1_gaps.parquet',index=False)
print('pit rows',len(out),'matched',round(out.pit_match.mean(),3),'lag median',out.pit_lag_days.median(),'p95',out.pit_lag_days.quantile(.95),'gap filings',len(g),'ciks',g.cik.nunique())
o=out[(out.ticker=='ORCL')&(out.timeframe=='quarterly')].sort_values('period_end').tail(4)[['period_end','filing_date','pit_filing_date','pit_lag_days']];print(o.to_string())
