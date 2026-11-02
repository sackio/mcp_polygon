import urllib.request,zipfile,io,os,sys,time,pandas as pd
H={'User-Agent':'Ben Sack research ben@sack.io'}
TAGS=set("""Assets AssetsCurrent Liabilities LiabilitiesCurrent LiabilitiesAndStockholdersEquity StockholdersEquity StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest CashAndCashEquivalentsAtCarryingValue LongTermDebt LongTermDebtNoncurrent Revenues RevenueFromContractWithCustomerExcludingAssessedTax SalesRevenueNet CostOfRevenue GrossProfit OperatingIncomeLoss NetIncomeLoss ProfitLoss EarningsPerShareDiluted EarningsPerShareBasic WeightedAverageNumberOfDilutedSharesOutstanding WeightedAverageNumberOfSharesOutstandingBasic CommonStockSharesOutstanding EntityCommonStockSharesOutstanding PropertyPlantAndEquipmentNet InterestExpense IncomeTaxExpenseBenefit DepreciationDepletionAndAmortization NetCashProvidedByUsedInOperatingActivities PaymentsToAcquirePropertyPlantAndEquipment ResearchAndDevelopmentExpense SellingGeneralAndAdministrativeExpense InventoryNet AccountsReceivableNetCurrent Goodwill IntangibleAssetsNetExcludingGoodwill RetainedEarningsAccumulatedDeficit PaymentsForRepurchaseOfCommonStock PaymentsOfDividends CommonStockValue""".split())
FORMS={'10-K','10-Q','10-K/A','10-Q/A','10-KT','10-KT/A','10-QT'}
def run(y,q):
    tag=f'{y}q{q}';outp=f'/tmp/fsds/out/{tag}.parquet'
    if os.path.exists(outp): return
    zp=f'/tmp/fsds/zips/{tag}.zip'
    for i in range(4):
        try:
            if not os.path.exists(zp):
                req=urllib.request.Request(f'https://www.sec.gov/files/dera/data/financial-statement-data-sets/{tag}.zip',headers=H)
                with urllib.request.urlopen(req,timeout=120) as r,open(zp+'.part','wb') as f:
                    while True:
                        c=r.read(1<<20)
                        if not c: break
                        f.write(c)
                os.rename(zp+'.part',zp)
            break
        except Exception as e:
            print(tag,'dl err',str(e)[:60],flush=True);time.sleep(10*(i+1))
    else: return
    z=zipfile.ZipFile(zp)
    sub=pd.read_csv(z.open('sub.txt'),sep='\t',dtype=str,usecols=['adsh','cik','name','sic','form','period','fy','fp','filed','accepted','prevrpt','detail'],low_memory=False)
    sub=sub[sub.form.isin(FORMS)]
    ok=set(sub.adsh);parts=[]
    for ch in pd.read_csv(z.open('num.txt'),sep='\t',dtype={'adsh':str,'tag':str,'version':str,'ddate':str,'qtrs':str,'uom':str,'coreg':str,'segments':str},usecols=['adsh','tag','version','ddate','qtrs','uom','value','coreg','segments'],chunksize=2_000_000,low_memory=False):
        ch=ch[ch.adsh.isin(ok)&ch.tag.isin(TAGS)&ch.coreg.isna()&ch.segments.isna()]
        if len(ch): parts.append(ch.drop(columns=['coreg','segments']))
    n=pd.concat(parts) if parts else pd.DataFrame(columns=['adsh','tag','version','ddate','qtrs','uom','value'])
    n['value']=pd.to_numeric(n.value,errors='coerce')
    o=n.merge(sub,on='adsh',how='left')
    o.to_parquet(outp,index=False);print(tag,len(o),flush=True)
    os.remove(zp)
for y in range(2009,2027):
    for q in range(1,5):
        if (y,q)>(2026,3): break
        run(y,q)
print('ALLDONE',flush=True)
