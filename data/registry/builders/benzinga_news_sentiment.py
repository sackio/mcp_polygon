"""Benzinga news (raw corpus /mnt/store/zpolygon/benzinga_news_v1, 2009+) -> per-ticker Loughran-McDonald word counts.
Outputs (refdata/): benzinga_news_sentiment.parquet (one row per article x ticker), benzinga_news_sentiment_daily.parquet (ticker x ET date), benzinga_news_sentiment_coverage.parquet (per year).
Text = TITLE and TEASER only (body NOT scored: too large; teaser is HTML-entity-decoded, tags stripped). Tokens = [A-Za-z]+ upper-cased, matched to builders/lm_pos_neg_words.csv (LM Master Dictionary 2011 via pysentiment2 0.1.1; 354 positive, 2,355 negative words; no negation handling).
Columns: pos_t/neg_t/n_t (title positive/negative/total tokens), pos_x/neg_x/n_x (teaser). published_at = UTC. available_at = published_at (article level, exact). Daily: date_et = published_at in America/New_York; available_at = 23:59 ET of date_et (conservative INFERRED); n_articles, sums, tone_t=(pos_t-neg_t)/(pos_t+neg_t), tone_tx on title+teaser; NaN when no LM words.
Articles with empty `tickers` are kept only in the coverage table. Incremental: re-reads files of the last 3 days; FULL=1 rebuilds. Env START=YYYY-MM-DD limits the full run's start.
SOURCES (quantum-data 31357eb0, navigator 310abc68, 12-07): ET dates before MIND_FROM (2026-08-20, navigator ec74ef22) come from the raw corpus (frozen 2026-08-20);
from MIND_FROM on, from mind's news_articles (source benzinga, vendor polygon = the live lane), read from the parquet extract MIND_SRC that
mind exports (columns article_id,title,teaser,published_at,ingested_at,revised_at,tickers). Same tokenizer and lexicon for both. Mind rows:
article available_at = max(ingested_at, revised_at) (a revised title/teaser is only known once revised; never earlier than the ingest);
deduped on article_id. Daily available_at = max(23:59 ET of date_et, max article available_at), so a day's row is never visible before
the day closes nor before its last article was seen. OVERLAP=1 writes the raw-vs-mind per-day diff for 2026-07-29..2026-08-19 to OVERLAP_OUT."""
import os,re,sys,html,glob,datetime as dt,pandas as pd,pyarrow.dataset as ds
from concurrent.futures import ProcessPoolExecutor
B='/mnt/store/zpolygon/benzinga_news_v1/'
R=os.environ.get('REFDATA','/mnt/nas/data/code/forks/mcp_polygon/data/refdata/')
MIND_FROM=pd.Timestamp('2026-08-20')   # navigator ec74ef22: first ET day the raw corpus lacks; mind's lane carries ~0.91x weekday / ~0.26x weekend articles (break_at on n_articles)
MIND_SRC=os.environ.get('MIND_SRC','/mnt/overflow/massive/mind_benzinga_news/mind_benzinga_news.parquet')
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
def score(t):
    a=[cnt(x) for x in t.title.fillna('')];b=[cnt(x) for x in t.teaser.fillna('')]
    t['pos_t'],t['neg_t'],t['n_t']=zip(*a) if a else ([],[],[]);t['pos_x'],t['neg_x'],t['n_x']=zip(*b) if b else ([],[],[])
    return t
def mind_rows():
    m=pd.read_parquet(MIND_SRC,columns=['article_id','title','teaser','published_at','ingested_at','revised_at','tickers'])
    assert len(m) and m.ingested_at.notna().all(),'mind extract empty or missing ingested_at'
    m=m.sort_values('ingested_at').drop_duplicates('article_id')
    for c in ('published_at','ingested_at','revised_at'):m[c]=pd.to_datetime(m[c],utc=True)
    m['available_at']=m[['ingested_at','revised_at']].max(axis=1)
    m=score(m);m['tk']=m.tickers.fillna('').map(lambda s:[x for x in s.split(',') if x])
    m=m[m.tk.map(len)>0].copy();m['n_tickers']=m.tk.map(len)
    m=m.explode('tk').rename(columns={'tk':'ticker'}).drop(columns=['title','teaser','tickers','ingested_at','revised_at'])
    return m.drop_duplicates(['article_id','ticker'])
def et_date(ts):return ts.dt.tz_convert('America/New_York').dt.tz_localize(None).dt.normalize()
def daily(n):
    n=n.copy();n['date_et']=et_date(n.published_at)
    g=n.groupby(['ticker','date_et']).agg(n_articles=('article_id','nunique'),pos_t=('pos_t','sum'),neg_t=('neg_t','sum'),n_t=('n_t','sum'),pos_x=('pos_x','sum'),neg_x=('neg_x','sum'),n_x=('n_x','sum'),last_seen=('available_at','max')).reset_index()
    g['tone_t']=(g.pos_t-g.neg_t)/(g.pos_t+g.neg_t).where((g.pos_t+g.neg_t)>0)
    g['tone_tx']=((g.pos_t+g.pos_x)-(g.neg_t+g.neg_x))/((g.pos_t+g.pos_x+g.neg_t+g.neg_x).where((g.pos_t+g.pos_x+g.neg_t+g.neg_x)>0))
    close=(g.date_et+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    g['available_at']=pd.concat([close,g.last_seen],axis=1).max(axis=1)
    return g.drop(columns='last_seen')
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
    raw=n[et_date(n.published_at)<MIND_FROM]
    mall=mind_rows();m=mall[et_date(mall.published_at)>=MIND_FROM]
    if os.environ.get('OVERLAP'):
        A,Z=pd.Timestamp('2026-07-29'),pd.Timestamp('2026-08-19')   # the two lanes overlap
        o=n[(et_date(n.published_at)>=A)&(et_date(n.published_at)<=Z)]
        mo=mall[(et_date(mall.published_at)>=A)&(et_date(mall.published_at)<=Z)]
        def day(x):
            x=x.assign(d=et_date(x.published_at));a_=x.drop_duplicates('article_id').groupby('d').size().rename('articles')
            g_=x.groupby('d')[['pos_t','neg_t','pos_x','neg_x']].sum()
            g_['tone_t']=(g_.pos_t-g_.neg_t)/(g_.pos_t+g_.neg_t);g_['tone_tx']=(g_.pos_t+g_.pos_x-g_.neg_t-g_.neg_x)/(g_.pos_t+g_.pos_x+g_.neg_t+g_.neg_x)
            return g_[['tone_t','tone_tx']].join(a_).join(x.groupby('d').size().rename('ticker_rows'))
        dr,dm=daily(o),daily(mo);k=['ticker','date_et']
        tk=dr.merge(dm,on=k,how='outer',suffixes=('_raw','_mind'),indicator=True)
        both=tk[tk._merge=='both']
        tkd=tk.groupby('date_et').agg(td_raw=('n_articles_raw','count'),td_mind=('n_articles_mind','count'),td_both=('_merge',lambda s:(s=='both').sum())).rename_axis('d')
        eq=both.assign(n_eq=both.n_articles_raw==both.n_articles_mind,t_eq=(both.tone_tx_raw-both.tone_tx_mind).abs().fillna(0)<1e-12).groupby('date_et')[['n_eq','t_eq']].mean().rename_axis('d')
        out=day(o).join(day(mo),lsuffix='_raw',rsuffix='_mind').join(tkd).join(eq)
        for c in ('articles','ticker_rows','tone_t','tone_tx'):out[c+'_diff']=out[c+'_mind']-out[c+'_raw']
        out.reset_index().to_csv(os.environ.get('OVERLAP_OUT','/tmp/bns_overlap.tsv'),sep='\t',index=False,float_format='%.6g')
        print(out[['articles_raw','articles_mind','tone_tx_raw','tone_tx_mind','td_raw','td_mind','n_eq','t_eq']].to_string())
    g=pd.concat([daily(raw),daily(m)],ignore_index=True).sort_values(['ticker','date_et']).reset_index(drop=True)
    assert (g.available_at>=(g.date_et+pd.Timedelta(hours=23,minutes=58)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')).all(),'daily row visible before its day closes'
    g.to_parquet(R+'benzinga_news_sentiment_daily.parquet',index=False)
    if old is None:
        cv=pd.DataFrame([dict(year=int(y),files=c[0],articles=c[1],articles_with_ticker=c[2]) for y,c in sorted(cov.items())])
        yy=n.published_at.dt.year;cv=cv.merge(pd.DataFrame({'year':yy.unique()}).assign(),on='year',how='left')
        cv=cv.merge(n.groupby(yy).agg(article_ticker_rows=('article_id','size'),distinct_tickers=('ticker','nunique'),with_title_lm=('n_t',lambda s:(s>0).mean())).reset_index().rename(columns={'published_at':'year'}),on='year',how='left')
        cv.to_parquet(R+'benzinga_news_sentiment_coverage.parquet',index=False);print(cv.to_string())
    print('article-ticker rows',len(n),'mind rows',len(m),'daily rows',len(g),g.date_et.min(),g.date_et.max())
