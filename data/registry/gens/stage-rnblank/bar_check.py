"""Bar check of out/full.parquet and the live file: does each new ticker start trading the session after the old one stops?"""
import os, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)) + '/'; RD = H + '../../../refdata/'; K = ['old_ticker', 'new_ticker', 'effective_date']
a, l = pd.read_parquet(H + 'out/full.parquet'), pd.read_parquet(RD + 'ticker_renames_pit_v1.parquet')
m = l.merge(a, on=K, how='outer', suffixes=('_live', ''), indicator=True); m['w'] = m._merge.map({'left_only': 'gone', 'right_only': 'new', 'both': 'kept'}).astype(str); m['src'] = m.source.fillna(m.source_live)
import duckdb   # bar check: in a real rename the new ticker's first bar is the session after the old ticker's last
B = RD + 'stock_day_aggs_unadj.parquet'; con = duckdb.connect(); con.execute("set threads=2; set memory_limit='4GB'")
x = m[~m.old_ticker.str.contains('.PR', regex=False) & ~m.new_ticker.str.contains('.PR', regex=False)][K + ['src', 'w']].copy();  x['i'] = range(len(x)); con.register('x0', x); con.execute('create table x as select *, cast(effective_date as date) e from x0')
q = con.execute(f"""with b as (select upper(ticker) t, cast(date as date) d, c from read_parquet('{B}') where upper(ticker) in (select old_ticker from x union select new_ticker from x)),
  s as (select d, row_number() over (order by d) n from (select distinct d from b)),
  o as (select i, max(d) od, arg_max(c, d) oc from x join b on b.t = x.old_ticker and d between e - 75 and e + 3 group by i),
  w as (select i, min(d) nd, arg_min(c, d) nc from x join b on b.t = x.new_ticker and d between e - 75 and e + 10 group by i),
  z as (select i, max(d) later from x join b on b.t = x.old_ticker and d between e + 4 and e + 60 group by i)
  select x.*, od, nd, sn.n - so.n gap, nc / oc px, later from x left join o using (i) left join w using (i) left join z using (i) left join s so on so.d = od left join s sn on sn.d = nd""").df()
q['bars'] = 'no bars for one side'; h = q.gap.notna()
q.loc[h, 'bars'] = pd.cut(q.gap[h], [-999, 0, 1, 5, 999], labels=['overlap', 'next session', '2-5 sessions', '>5 sessions']).astype(str); q.loc[q.later.notna(), 'bars'] = 'old still trades after'
q['price_ok'] = q.px.between(0.67, 1.5)
print(q.groupby(['src', 'w', 'bars']).agg(n=('i', 'size'), price_ok=('price_ok', 'mean')).round(2).to_string()); q.drop(columns=['e', 'i']).to_csv(H + 'out/bars.tsv', sep='\t', index=False)
bad = q[(q.w != 'gone') & (q.src == 'cik') & q.bars.isin(['overlap', 'old still trades after', '>5 sessions'])]
for v, g_ in bad.groupby('bars'): print(v, [f'{r.old_ticker}>{r.new_ticker}@{r.effective_date}' for r in g_.head(45).itertuples()])
