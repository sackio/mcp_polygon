import sys,os,json
sys.path.insert(0,os.environ['QF_PIPELINE'])
from qfdata.asof import store_door as D
n,cc=sys.argv[1],sys.argv[2]
con=D._con(); con.execute("set threads=3"); con.execute("set memory_limit='6GB'")
V=f"read_parquet('{D._store_dir(n)}/versions.parquet')"
extra=f', epoch_ns(try_cast("{cc}" as timestamptz)) c' if cc!='-' and not cc.startswith('#') else (f', cast("{cc[1:]}" as bigint) c' if cc.startswith('#') else ', null::bigint c')
con.execute(f"create temp table t as select seq, visible_at s from {D._src(n)}")
q=con.execute(f"with r as (select seq,visible_at v{extra} from {V}) select count(*),count(distinct r.seq),count(*) filter(s<v),count(*) filter(s<c and v>=(select coalesce(epoch_ns(try_cast('{json.load(open(os.environ['QF_REGISTRY_V0'])) and D.entry(n).get('revisions',{}).get('from') or '1900-01-01'}' as timestamptz)),0))),count(*) filter(s>v+3*86400000000000), count(*) filter(s>v), hash(sum(s::hugeint)), median(s-v)/3.6e12 from r join t using(seq)").fetchone()
print(n,os.environ['TAG'],*q,flush=True)
