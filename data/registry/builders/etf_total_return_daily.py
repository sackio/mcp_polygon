"""Daily TOTAL-RETURN series for every ETF/ETN/ETS/ETV -> refdata/etf_total_return_daily_v1.parquet.
ret_tr_t = (c_adj_t + div_adj_t) / c_adj_{t-1} - 1, dividends reinvested at the close of the ex-date
(div_adj = cash_amount * c_adj/c on that bar, so the cash is on the same split basis as c_adj).
Sources: stock_day_aggs_adj (split-adjusted closes, 2003-09+), dividends_all (cash, USD; equal
payments on one ex-date both count, except LISTED_TWICE; an ex-date with no bar moves to the next bar), ticker_reference_us (type list).
QQQQ (2004-12-01..2011-03-22) is stitched into QQQ. SPY/QQQ/IWM before their first Massive bar are
spliced from yahoo_spy_qqq_iwm_daily_full adjclose returns (source='yahoo').
knowable_at (UTC): the next XNYS session after D at 14:55:59 ET, the release rule of stock_day_aggs_adj that row D's close comes
from (quantum-navigator 11-29, massive/pa8, plan:P1). Rows past the closure list's last year are NaT (never knowable), not a guess.
Usage: etf_total_return_daily.py  (full rebuild; validates SPY/QQQ/IWM against yahoo adjclose)
       etf_total_return_daily.py add-knowable  (add knowable_at to the built file in place; rows and other columns untouched)."""
import numpy as np,pandas as pd,pyarrow.parquet as pq,pyarrow.compute as pc,os,sys
sys.path.insert(0,os.environ.get('REGISTRY_DIR','/mnt/nas/data/code/forks/mcp_polygon/data/registry'))
import visible
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';OUT=R+'etf_total_return_daily_v1.parquet'
TYPES=['ETF','ETN','ETS','ETV']
# one payment the vendor lists under two ids, each checked against Yahoo's dividend history (quantum-data cc1992ce, 2026-12-31,
# staging/divdup-1231/qd-dupcmp.csv). Other equal pairs are two real payments (FTSM 2014-12-23) or unsettled: both count.
LISTED_TWICE={('ALK','2015-08-14'),('CSM','2016-03-23'),('DNP','2024-01-30'),('DNP','2024-02-28'),('DNP','2024-03-27'),('EFAS','2017-12-28'),
 ('FBND','2015-06-26'),('HOOW','2025-10-20'),('HSHP','2024-04-18'),('LKOR','2019-04-01'),('QQQY','2024-07-01'),('RYZ','2026-12-03'),
 ('STX','2008-04-30'),('SUB','2018-08-01'),('TEL','2014-05-28'),('VCIT','2017-12-26'),('WDTE','2024-12-05')}
SETTLED={('FTSM','2014-12-23')}
REL={'calendar':'XNYS','bdays':1,'at':'14:55:59'}

def knowable(d):
    """next XNYS session after date d, 14:55:59 America/New_York, as UTC."""
    s=visible._sessions_after(pd.Series(pd.DatetimeIndex(d).normalize()),REL)+visible._at(REL)
    return pd.DatetimeIndex(s).tz_localize('America/New_York').tz_convert('UTC')

def drop_listed_twice(d):
    """d: ticker, date, cash_amount, id. Same id once; second of an equal pair dropped only when listed above."""
    d=d.drop_duplicates('id'); pair=d.duplicated(['ticker','date','cash_amount'])
    key=pd.Series(list(zip(d.ticker,d.date.dt.strftime('%Y-%m-%d'))),index=d.index)
    new=sorted(set(key[pair])-LISTED_TWICE-SETTLED)
    if new: print('UNSETTLED equal same-day dividends, both counted:',new)
    return d[~(pair&key.isin(LISTED_TWICE))]

def main():
    if sys.argv[1:]==['add-knowable']:
        o=pd.read_parquet(OUT);n=len(o);o['knowable_at']=knowable(o.date);assert len(o)==n
        o.to_parquet(OUT+'.tmp',index=False);os.replace(OUT+'.tmp',OUT)
        print('knowable_at added',n,o.knowable_at.min(),o.knowable_at.max(),'NaT',int(o.knowable_at.isna().sum()));return
    ref=pd.read_parquet(R+'ticker_reference_us.parquet',columns=['ticker','type'])
    etf=set(ref.ticker[ref.type.isin(TYPES)])|{'QQQQ'}
    t=pq.read_table(R+'stock_day_aggs_adj.parquet',columns=['date','ticker','c','c_adj'],
                    filters=[('ticker','in',sorted(etf))]).to_pandas()
    t['date']=pd.to_datetime(t.date)
    q=(t.ticker=='QQQQ')&t.date.between('2004-12-01','2011-03-22');t=t[(t.ticker!='QQQQ')|q].copy()
    t.loc[t.ticker=='QQQQ','ticker']='QQQ'
    t=t.dropna(subset=['c','c_adj']).query('c>0 and c_adj>0').drop_duplicates(['ticker','date']).sort_values(['ticker','date'])
    d=pd.read_parquet(R+'dividends_all.parquet',columns=['ticker','ex_dividend_date','cash_amount','currency','id'])
    d=d[d.ticker.isin(etf)&((d.currency=='USD')|d.currency.isna())&(d.cash_amount>0)].copy()
    d.loc[d.ticker=='QQQQ','ticker']='QQQ'
    d['date']=pd.to_datetime(d.ex_dividend_date,errors='coerce');d=d.dropna(subset=['date'])
    d=drop_listed_twice(d)
    # ex-date without a bar -> next bar of that ticker
    bars=t[['ticker','date']]
    d=pd.merge_asof(d.sort_values('date'),bars.sort_values('date').rename(columns={'date':'bdate'}),
                    left_on='date',right_on='bdate',by='ticker',direction='forward',
                    tolerance=pd.Timedelta(days=7)).dropna(subset=['bdate'])
    d=d.groupby(['ticker','bdate'],as_index=False).cash_amount.sum().rename(columns={'bdate':'date','cash_amount':'div_cash'})
    t=t.merge(d,on=['ticker','date'],how='left');t['div_cash']=t.div_cash.fillna(0.0)
    t['div_adj']=t.div_cash*t.c_adj/t.c
    prev=t.groupby('ticker').c_adj.shift(1)
    t['ret_tr']=(t.c_adj+t.div_adj)/prev-1
    t['source']='massive'
    # splice yahoo before first massive bar
    y=pd.read_parquet(R+'yahoo_spy_qqq_iwm_daily_full.parquet',columns=['symbol','date','adjclose']);y['date']=pd.to_datetime(y.date)
    parts=[]
    for s in ['SPY','QQQ','IWM']:
        first=t.loc[t.ticker==s,'date'].min()
        ys=y[y.symbol==s].sort_values('date');ys=ys.assign(ret_tr=ys.adjclose.pct_change())
        pre=ys[ys.date<first]
        if len(pre):
            # the first massive bar has no prior massive close: take its return from yahoo
            fr=ys.loc[ys.date==first,'ret_tr']
            if len(fr):t.loc[(t.ticker==s)&(t.date==first),'ret_tr']=fr.iloc[0]
            parts.append(pd.DataFrame({'date':pre.date,'ticker':s,'ret_tr':pre.ret_tr,'source':'yahoo'}))
    t=pd.concat([t]+parts,ignore_index=True).sort_values(['ticker','date'])
    t['tr_index']=(1+t.ret_tr.fillna(0)).groupby(t.ticker).cumprod()
    # validation vs yahoo adjclose, overlap 2003-09+
    for s in ['SPY','QQQ','IWM']:
        a=t[(t.ticker==s)&(t.source=='massive')].set_index('date').ret_tr
        b=y[y.symbol==s].set_index('date').adjclose.pct_change()
        j=pd.concat([a,b],axis=1,keys=['m','y']).dropna()
        ann=lambda x:(1+x).prod()**(252/len(x))-1
        print(f"{s}: n={len(j)} corr={j.m.corr(j.y):.6f} med|diff|bps={1e4*(j.m-j.y).abs().median():.3f} "
              f"p99|diff|bps={1e4*(j.m-j.y).abs().quantile(.99):.2f} ann_m={ann(j.m):.4%} ann_y={ann(j.y):.4%}")
    o=t[['date','ticker','c','c_adj','div_cash','div_adj','ret_tr','tr_index','source']].copy();o['knowable_at']=knowable(o.date)
    o.to_parquet(OUT+'.tmp',index=False);os.replace(OUT+'.tmp',OUT)
    print('wrote',len(o),o.ticker.nunique(),o.date.min().date(),o.date.max().date(),'div rows',int((o.div_cash>0).sum()))

if __name__=='__main__':main()
