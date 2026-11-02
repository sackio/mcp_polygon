"""Benzinga news (raw corpus /mnt/store/zpolygon/benzinga_news_v1, 2009+) -> per-ticker Loughran-McDonald word counts.
Outputs (refdata/): benzinga_news_sentiment.parquet (one row per article x ticker), benzinga_news_sentiment_daily.parquet (ticker x ET date), benzinga_news_sentiment_coverage.parquet (per year).
Text = TITLE and TEASER only (body NOT scored: too large; teaser is HTML-entity-decoded, tags stripped). Tokens = [A-Za-z]+ upper-cased, matched to builders/lm_pos_neg_words.csv (LM Master Dictionary 2011 via pysentiment2 0.1.1; 354 positive, 2,355 negative words; no negation handling).
Columns: pos_t/neg_t/n_t (title positive/negative/total tokens), pos_x/neg_x/n_x (teaser). published_at = UTC. available_at = published_at (article level, exact). Daily: date_et = published_at in America/New_York; available_at = 23:59 ET of date_et (conservative INFERRED); n_articles, sums, tone_t=(pos_t-neg_t)/(pos_t+neg_t), tone_tx on title+teaser; NaN when no LM words.
Articles with empty `tickers` are kept only in the coverage table. Incremental: re-reads files of the last 3 days; FULL=1 rebuilds. Env START=YYYY-MM-DD limits the full run's start."""
import os,re,sys,html,glob,datetime as dt,pandas as pd,pyarrow.dataset as ds
from concurrent.futures import ProcessPoolExecutor
B='/mnt/store/zpolygon/benzinga_news_v1/'
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
W=pd.read_csv(os.path.join(os.path.dirname(os.path.abspath(__file__)),'lm_pos_neg_words.csv'))
POS=set(W[W.pos==1].Word);NEG=set(W[W.neg==1].Word)
TOK=re.compile(r'[A-Za-z]+');TAG=re.compile(r'<[^>]+>')
def cnt(s):
    if not s:return 0,0,0
    w=[x.upper() for x in TOK.findall(TAG.sub(' ',html.unescape(s)))]
    return sum(x in POS for x in w),sum(x in NEG for x in w),len(w)
def one(f):
    try:t=ds.dataset(f).to_table(columns=['article_id','title','teaser','published_at','tickers']).to_pandas()
    except Exception as e:return f,None,str(e)[:80]
    n_all=len(t)
    a=[cnt(x) for x in t.title];b=[cnt(x) for x in t.teaser]
    t['pos_t'],t['neg_t'],t['n_t']=zip(*a) if a else ([],[],[]);t['pos_x'],t['neg_x'],t['n_x']=zip(*b) if b else ([],[],[])
    t['tk']=t.tickers.fillna('').map(lambda s:[x for x in s.split(',') if x])
    n_tick=int((t.tk.map(len)>0).sum())
    t=t[t.tk.map(len)>0].copy();t['n_tickers']=t.tk.map(len)
    t=t.explode('tk').rename(columns={'tk':'ticker'}).drop(columns=['title','teaser','tickers'])
    return f,t,(n_all,n_tick)
def files(a,b):
    out=[]
    for d in pd.date_range(a,b):
        f=f'{B}{d:%Y}/{d:%m}/{d:%Y-%m-%d}.parquet'
        if os.path.exists(f):out.append(f)
    return out
if __name__=='__main__':
    O=R+'benzinga_news_sentiment.parquet'
    old=None if os.environ.get('FULL') or not os.path.exists(O) else pd.read_parquet(O)
    today=dt.date.today()
    a=pd.Timestamp(os.environ.get('START','2009-01-01')) if old is None else (old.published_at.max().tz_convert(None).normalize()-pd.Timedelta(days=3))
    fs=files(a,today)
    cov={}
    parts=[]
    with ProcessPoolExecutor(4) as ex:
        for f,t,info in ex.map(one,fs,chunksize=16):
            y=f.split('/')[-3]
            if t is None:print('FAIL',f,info,flush=True);continue
            c=cov.setdefault(y,[0,0,0]);c[0]+=1;c[1]+=info[0];c[2]+=info[1];parts.append(t)
    n=pd.concat(parts,ignore_index=True)
    n['published_at']=pd.to_datetime(n.published_at,unit='ms',utc=True)
    n['available_at']=n.published_at
    n=n.drop_duplicates(['article_id','ticker'])
    if old is not None:
        old=old[old.published_at<n.published_at.min()];n=pd.concat([old,n],ignore_index=True)
    n=n.sort_values(['published_at','article_id']).reset_index(drop=True)
    n.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O)
    et=n.published_at.dt.tz_convert('America/New_York')
    n['date_et']=et.dt.tz_localize(None).dt.normalize()
    g=n.groupby(['ticker','date_et']).agg(n_articles=('article_id','nunique'),pos_t=('pos_t','sum'),neg_t=('neg_t','sum'),n_t=('n_t','sum'),pos_x=('pos_x','sum'),neg_x=('neg_x','sum'),n_x=('n_x','sum')).reset_index()
    with pd.option_context('mode.use_inf_as_na',True):
        g['tone_t']=(g.pos_t-g.neg_t)/(g.pos_t+g.neg_t).where((g.pos_t+g.neg_t)>0)
        g['tone_tx']=((g.pos_t+g.pos_x)-(g.neg_t+g.neg_x))/((g.pos_t+g.pos_x+g.neg_t+g.neg_x).where((g.pos_t+g.pos_x+g.neg_t+g.neg_x)>0))
    g['available_at']=(g.date_et+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    g.to_parquet(R+'benzinga_news_sentiment_daily.parquet',index=False)
    if old is None:
        cv=pd.DataFrame([dict(year=int(y),files=c[0],articles=c[1],articles_with_ticker=c[2]) for y,c in sorted(cov.items())])
        yy=n.published_at.dt.year;cv=cv.merge(pd.DataFrame({'year':yy.unique()}).assign(),on='year',how='left')
        cv=cv.merge(n.groupby(yy).agg(article_ticker_rows=('article_id','size'),distinct_tickers=('ticker','nunique'),with_title_lm=('n_t',lambda s:(s>0).mean())).reset_index().rename(columns={'published_at':'year'}),on='year',how='left')
        cv.to_parquet(R+'benzinga_news_sentiment_coverage.parquet',index=False);print(cv.to_string())
    print('article-ticker rows',len(n),'daily rows',len(g),n.published_at.min(),n.published_at.max())
