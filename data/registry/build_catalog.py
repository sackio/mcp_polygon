#!/usr/bin/env python3
"""Regenerate data/registry/catalog.json from the parquet files under data/refdata (auto fields only).
Hand-written fields (description, source, builder, refresh, traps, owner) live in data/registry/meta.json
keyed by dataset name and are merged in. Run: python3 data/registry/build_catalog.py"""
import json,os,glob,re,time
import pyarrow.parquet as pq
R=os.path.dirname(os.path.abspath(__file__));D=os.path.join(R,'..','refdata')
# 11-21: a pod that mounts only part of the NAS (fun-model-live via publish_signal.py, 07:01 ET 11-19..21) saw 48 paths as MISSING and
# overwrote the fleet's catalog. Refuse to write from a partial view; the server5 watchdog --catalog run (every 4h) picks up the change.
_VIEW=('/mnt/nas/data/bellwether','/mnt/nas/data/quantum/zticker','/mnt/nas/data/code/mind','/mnt/nas/data/code/forks/alpaca-mcp-server','/mnt/overflow/tradedesk','/mnt/server5/zquantum','/mnt/server4_store/zquantum')
_lost=[x for x in _VIEW if not os.path.isdir(x)]
if _lost and os.environ.get('BUILD_CATALOG_PARTIAL')!='1':
    print(f'build_catalog: partial view on {os.uname().nodename} (absent: {", ".join(_lost)}); catalog.json/status.json NOT written. server5 watchdog --catalog rebuilds within 4h.')
    raise SystemExit(0)
meta=json.load(open(os.path.join(R,'meta.json'))) if os.path.exists(os.path.join(R,'meta.json')) else {}
out=[]
def one(p,name):
    f=pq.ParquetFile(p);m=f.metadata;e={'name':name,'path':os.path.abspath(p),'rows':m.num_rows,'bytes':os.path.getsize(p),'columns':[(c.name,str(c.type)) for c in f.schema_arrow],'mtime':time.strftime('%Y-%m-%dT%H:%M:%S',time.localtime(os.path.getmtime(p)))}
    names=f.schema_arrow.names
    ix=[]
    try:
        pm=f.schema_arrow.pandas_metadata or {}
        ix=[c for c in pm.get('index_columns',[]) if isinstance(c,str) and c in names]
        ix=[c for c in ix if 'date' in str(f.schema_arrow.field(c).type) or 'timestamp' in str(f.schema_arrow.field(c).type)]
    except Exception: pass
    for dc in tuple(ix)+('date','ts','asof_d','published_at','period_end','execution_date','ex_dividend_date','snap','decision_date','obs_month'):
        if dc in names:
            try:
                i=names.index(dc);mn=mx=None
                for rg in range(m.num_row_groups):
                    s=m.row_group(rg).column(i).statistics
                    if s and s.has_min_max:
                        mn=s.min if mn is None or s.min<mn else mn;mx=s.max if mx is None or s.max>mx else mx
                e['range_col']=dc;e['min']=str(mn);e['max']=str(mx)
            except Exception: pass
            break
    e.update(meta.get(name,{}));return e
for p in sorted(glob.glob(os.path.join(D,'*.parquet'))): out.append(one(p,os.path.basename(p)[:-8]))
for d in sorted(glob.glob(os.path.join(D,'*/'))):
    if os.path.basename(d.rstrip('/')).startswith('_'): continue  # builder scratch shards (merged into a registered parquet), not datasets
    fs=sorted(glob.glob(d+'*.parquet'))
    ok=[];rows=0
    for x in fs:
        try: rows+=pq.read_metadata(x).num_rows;ok.append(x)
        except Exception: pass  # skip files still being written
    fs=ok
    _claimed={os.path.realpath(v['path'] if os.path.isabs(str(v['path'])) else os.path.join(os.path.dirname(R),str(v['path']))) for v in meta.values() if isinstance(v,dict) and v.get('path')}
    if fs and all(os.path.realpath(x) in _claimed for x in fs): continue   # 12-19: every file here is a registered entry's path (insider/replay_scores.parquet), so the dir is not a dataset of its own
    if fs:
        n=os.path.basename(d.rstrip('/'));e={'name':n+'/','path':os.path.abspath(d),'files':len(fs),'rows':rows,'bytes':sum(os.path.getsize(x) for x in fs),'columns':[(c.name,str(c.type)) for c in pq.ParquetFile(fs[0]).schema_arrow],'first_file':os.path.basename(fs[0]),'last_file':os.path.basename(fs[-1])};e.update({**{k:v for k,v in meta.get(n,{}).items() if k not in ('path','kind')},**meta.get(n+'/',{})});out.append(e)   # an entry written under 'n' counts too (12-23: four folder datasets served no description or traps)
def _ex(p):  # NFS stat can fail transiently under load (false MISSING 10-23 20:44): re-check before declaring a path gone
    for _i in range(3):
        if os.path.exists(p):return True
        time.sleep(2)
    return False
def _root(p):  # top dir a path hangs off: /mnt/nas/data/code/<project>, /mnt/nas/data/<area>, else /mnt/<mount>/<dir>
    q=p.split('/');return '/'.join(q[:6] if p.startswith('/mnt/nas/data/code/') else q[:5] if p.startswith('/mnt/nas/data/') else q[:4])
def _root_here(p):  # 11-18: publish_signal ran this from a pod mounting only the repo -> 106 false MISSING. Unmounted root = not checked, not MISSING
    r=_root(p)
    if '*' in r: return True
    try: return os.path.isdir(r) and any(True for _ in os.scandir(r))   # 11-21: an EMPTY root is a kubelet-made shadow of an unmounted path, not a mount
    except OSError: return False
ext=os.path.join(R,'external.json')
_S7='/mnt/s7bulk/'
_S7UP=[]
def _s7up():  # 12-20: server7 down -> every scandir of the soft autofs mount stalls ~minutes. One 3 s TCP probe of its nfsd/ssh, cached
    if not _S7UP:
        import socket as _so
        ok=False
        for port in (2049,4999):
            try: _so.create_connection(('192.168.0.90',port),3).close();ok=True;break
            except OSError: pass
        _S7UP.append(ok)
    return _S7UP[0]
def _s7here():  # 11-24: server5 has an EMPTY /mnt/s7bulk dir (not a mount); isdir alone read it as mounted
    if not _s7up(): return False
    try: return os.path.isdir(_S7) and any(True for _ in os.scandir(_S7))
    except OSError: return False
def _s7stat(paths):  # 11-17: fun-model moved to server7 (PVC s7bulk-tradedesk-ro); server5 has no /mnt/s7bulk, so stat it on server7 itself (one ssh, no glob)
    if not _s7up(): return None   # server7 down: entries report remote/unreachable, not MISSING
    if _s7here() or not paths: return {}
    import subprocess as _sp
    try:
        r=_sp.run(['timeout','40','ssh','-p','4999','-o','BatchMode=yes','-o','ConnectTimeout=8','ben@192.168.0.90','stat -c "%Y %s %n" -- '+' '.join("'"+x+"'" for x in paths)+' 2>/dev/null'],capture_output=True,text=True)
        if r.returncode in (124,255): return None   # 12-20 (openbb): server7 down, ssh failed with empty stdout -> {} -> 7 false MISSING. stat's own rc 1 (a path absent) is a real answer
        o=r.stdout
        return {l.split(' ',2)[2]:(float(l.split(' ')[0]),int(l.split(' ')[1])) for l in o.splitlines() if l.count(' ')>=2}
    except Exception: return None   # ssh itself failed: report remote-unchecked, not MISSING
def _tglob(p):
    """Files matching a path that may carry date templates (bars/YYYY-MM-DD/x/part-*.parquet). A templated directory
    level is resolved to its NEWEST match only (up to 3 tried), so a lane with years of partitions costs a few listings.
    12-13: glob has no {a,b} alternation; a brace group is expanded here (mind_events_backfill {rules,llm,edgar} read false MISSING)."""
    _b=re.search(r'\{([^{}]*,[^{}]*)\}',p)
    if _b: return [x for a in _b.group(1).split(',') for x in _tglob(p[:_b.start()]+a+p[_b.end():])]
    g=re.sub(r'<[A-Za-z_]+>','*',re.sub(r'YYYY(-?)MM\1DD',lambda m:'????'+m.group(1)+'??'+m.group(1)+'??',p).replace('YYYY','????'))
    parts=g.split('/')
    for i,c in enumerate(parts[:-1]):
        if any(ch in c for ch in '*?['):
            for d in sorted(glob.glob('/'.join(parts[:i+1])),reverse=True)[:3]:
                gl=_tglob(d+'/'+'/'.join(parts[i+1:]))
                if gl: return gl
            return []
    return glob.glob(g)
if os.path.exists(ext):
    _s7=_s7stat(sorted({x['path'] for x in json.load(open(ext)) if str(x.get('path','')).startswith(_S7) and '*' not in x['path'] and x.get('kind')!='lane'}))
    for e in json.load(open(ext)):
        p=e['path']
        import re as _r
        if e.get('kind')=='lane' or (str(p).startswith('/') and e.get('kind') not in ('api','store') and '{' not in p and (_root_here(p) or str(p).startswith(_S7)) and _r.search(r'<[A-Za-z_-]+>|YYYY|\*',p)):   # 11-26 (openbb): an s7bulk template is a lane even where /mnt/s7bulk is not mounted (opra_*_sorted read MISSING from server5; its root is statted on server7 below). 11-25: a templated path IS a lane whether or not the entry says kind=lane (alpaca_assets_intraday_pit_v1 <YYYY-MM-DD>/<HHMM> read MISSING)
            root=_r.split(r'<[A-Za-z_-]+>|YYYY|/[A-Za-z_]+=(?=\*|YYYY|<)|\*',p)[0].rstrip('/')  # any key=<template> partition (date=, day=, ...)
            _m=_r.search(r'<[A-Za-z_-]+>|YYYY|/[A-Za-z_]+=(?=\*|YYYY|<)|\*',p)
            if _m and not _m.group(0).startswith('/') and not p[:_m.start()].endswith('/'): root=os.path.dirname(p[:_m.start()])  # template mid-filename (UNIVERSE-pit-applyYYYYMMDD.tsv): root is the directory
            e['lane_root']=root;e['registered_by_reference']=True
            if root.startswith(_S7) and not _s7here():   # 11-24: server7-only lane (R/mind) read MISSING from server5; stat its root on server7
                _r7=_s7stat([root])
                if _r7 is None: e['missing']=False;e['remote']=True;e['checked_on']='server7 unreachable by ssh: not checked'
                else: e['missing']=root not in _r7;e['checked_on']='server7 (ssh stat)'
            else: e['missing']=not _ex(root)
            if not e['missing'] and _r.search(r'/[A-Za-z_]+=<[A-Za-z_]+>/[^/<>*]+\.parquet$',p):   # hive per-day lane: schema from the newest partition (one level, no walk)
                try:
                    _ds=sorted(x.name for x in os.scandir(root) if x.is_dir() and '=' in x.name)
                    if _ds:
                        _f=os.path.join(root,_ds[-1],os.path.basename(p));e['columns']=[(c.name,str(c.type)) for c in pq.ParquetFile(_f).schema_arrow if c.name!=_ds[-1].split('=')[0]];e['partitions']=len(_ds);e['last_partition']=_ds[-1]
                except OSError: pass
            out.append(e);continue
        if _ex(p):
            e['bytes']=os.path.getsize(p);_mt=os.path.getmtime(p)
            if os.path.isdir(p):
                try: _mt=max([_mt]+[x.stat().st_mtime for x in os.scandir(p)])  # dir mtime ignores in-place rewrites: use newest entry
                except OSError: pass
            e['mtime']=time.strftime('%Y-%m-%dT%H:%M:%S',time.localtime(_mt))
            if p.endswith('.parquet'):
                f=pq.ParquetFile(p);e['rows']=f.metadata.num_rows;e['columns']=[(c.name,str(c.type)) for c in f.schema_arrow]
                if 'range_col' not in e and 'min' not in e:
                    try: _r=one(p,e['name']);[e.__setitem__(k,_r[k]) for k in ('range_col','min','max') if k in _r and k not in e]
                    except Exception: pass
        elif p.startswith(_S7) and _s7 is not None and not _s7here() and '*' not in p and e.get('kind')!='lane':
            if p in _s7: e['bytes']=_s7[p][1];e['mtime']=time.strftime('%Y-%m-%dT%H:%M:%S',time.localtime(_s7[p][0]));e['checked_on']='server7 (ssh stat)'
            else: e['missing']=True
        elif p.startswith(_S7) and _s7 is None: e['remote']=True;e['checked_on']='server7 unreachable by ssh: not checked'
        elif p.startswith(('POST ','GET ','http','nfs://')): e['remote']=True  # live API reference or a mirror on another host (nfs://), not a local file
        elif not _root_here(p): e['remote']=True;e['checked_on']='root '+_root(p)+' not mounted where this ran ('+os.uname().nodename+'): not checked'
        elif '*' in p or re.search(r'YYYY|<[A-Za-z_]+>',p):
            import glob as _g
            gl=_tglob(p)
            if gl: e['bytes']=sum(os.path.getsize(x) for x in gl);e['mtime']=time.strftime('%Y-%m-%dT%H:%M:%S',time.localtime(max(os.path.getmtime(x) for x in gl)))
            else: e['missing']=True
        else: e['missing']=True
        e['registered_by_reference']=True;out.append(e)
# 11-28: a file under our own refdata/ that external.json also names was emitted twice (fundamentals_pit_v1,
# total_returns_daily_v1, sector_etf_iv_daily), and registry validation rejects duplicate names. One entry per name:
# the external.json entry wins (it carries the owner's fields); the scanned entry only fills keys it lacks.
_by={}
for e in out:
    n=e.get('name')
    if n not in _by: _by[n]=e;continue
    a,b=(_by[n],e) if _by[n].get('registered_by_reference') or not e.get('registered_by_reference') else (e,_by[n])
    for k,v in b.items(): a.setdefault(k,v)
    _by[n]=a
out[:]=list(_by.values())
import datetime as _dt,re as _re
def _upstream(e):
    if e.get('upstream'): return e['upstream']
    t=(str(e.get('source',''))+' '+str(e.get('owner',''))).lower()
    u=[k for k,pat in (('bellwether','bellwether'),('mind','\\bmind\\b'),('quantum-data','zticker|qf-|pivot|zquantum|qf data|bar corpus|signal tape'),('massive','massive|polygon|refdata|flatfile|stock_day_aggs|minute_aggs|day_aggs|opra|financials|benzinga|fred|cboe|minute|corpus|sec_filings|ticker_')) if _re.search(pat,t)]
    return '+'.join(u) if u else 'external/other'
_CAD={'daily':4,'weekly':10,'monthly':40,'quarterly':100}
def _maxage(refresh,cadence=None):
    # ⭐ meta `cadence` (quantum-data 11-15, navigator 02:23) is the structured cadence and wins over parsing `refresh` text:
    # daily | weekly | monthly | quarterly | hours:N | live | on-demand | STATIC:<reason> | STATIC-QUARANTINE:<reason>.
    c=str(cadence or '').strip().lower()
    if c:
        if c in _CAD: return _CAD[c]
        if c.startswith('hours:'):
            try: return int(-(-int(c[6:])//24))+1
            except ValueError: return None
        return None   # live / on-demand / static: never ages stale
    r=str(refresh or '').lower()
    hits=sorted((m.start(),v) for p,v in ((r'nightly|daily|every|hourly|10 min',4),(r'weekly',10),(r'monthly',40)) for m in [_re.search(p,r)] if m)
    return hits[0][1] if hits else None   # FIRST cadence word wins: "monthly: ... (daily regen)" is monthly
today=_dt.date.today()
_LIVE='/mnt/server6_nvme_c/massive-refdata/'
def _checked_mtime(p):
    """mtime of a .checked marker, from the live refdata copy where this host has it: the NAS copy is an hourly backup, and a stat that
    met the backup's rename at 09:26 on 12-23 failed and turned 4 polled, unchanged datasets STALE."""
    a,s,b=p.partition('/data/refdata/')
    if s and os.path.exists(_LIVE+b): return os.path.getmtime(_LIVE+b)
    return os.path.getmtime(p)
import json as _j
_FWD={}
try:
    _rds=_j.load(open(os.path.join(R,'registry_v0.json')))['datasets']
    for _n,_e in (_rds.items() if isinstance(_rds,dict) else ((x.get('name'),x) for x in _rds)):
        _f=(_e or {}).get('frontier') or {}
        if _f.get('kind')=='forward_schedule' and _f.get('max_age_s'):
            try: _FWD[_n]=(_j.load(open(os.path.join('/mnt/db/quantum/qf-data/asof',_n,'frontier.json')))['frontier']/1e9,float(_f['max_age_s']))
            except (OSError,ValueError,KeyError): pass   # no store yet: fall back to file mtime
except (OSError,ValueError,KeyError): pass
_st=os.path.join(R,'state.json');state=_j.load(open(_st)) if os.path.exists(_st) else {}
def _open_age(t0,t1):
    """Seconds from t0 to t1, less every whole NYSE non-session day (weekend, holiday) in between, so a daily input that lands only on
    trading days is not stale on Saturday or after a holiday. Holidays from exchange_calendars when installed, else weekends only."""
    import datetime as _d
    a,b=_d.datetime.fromtimestamp(t0,_d.timezone.utc).date(),_d.datetime.fromtimestamp(t1,_d.timezone.utc).date()
    try:
        import exchange_calendars as _xc
        _ss=set(_xc.get_calendar('XNYS').sessions_in_range(str(a),str(b)).date)
        shut=lambda d:d not in _ss
    except Exception:
        shut=lambda d:d.weekday()>=5
    off=sum(1 for i in range(1,(b-a).days) if shut(a+_d.timedelta(days=i)))
    return t1-t0-off*86400
# 12-26: external.json said daily while the signed registry said minute for the dividends pair, so every rewrite undid the change. Name any split.
try:
    _rc={x['name']:(x.get('stamping') or {}).get('asof_cadence') for x in _j.load(open(os.path.join(R,'registry_v0.json')))['datasets']}
    for e in out:
        if e.get('asof_cadence') and _rc.get(e.get('name')) and _rc[e['name']]!=e['asof_cadence']: print('CADENCE SPLIT',e['name'],'registry',_rc[e['name']],'catalog',e['asof_cadence'],'(fix external.json or meta.json)')
except (OSError,ValueError,KeyError) as _x: print('cadence check not run:',_x)
import sys;sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from heartbeat import judge as _beat
for e in out:
    e.setdefault('owner','massive' if not e.get('registered_by_reference') else e.get('owner','unknown'))
    e.setdefault('refresh','none/unspecified')
    e.setdefault('consumers','shared reference (all desks)' if not e.get('registered_by_reference') else 'unspecified')
    e['upstream']=str(_upstream(e))[:20]
    ma=_maxage(e.get('refresh'),e.get('cadence'));ref=e.get('max') or (e.get('last_file') or '')[:10] or (e.get('mtime') or '')[:10]
    try: age=(today-_dt.date.fromisoformat(str(ref)[:10])).days
    except Exception: age=None
    if age is not None and age<0: age=None   # future-dated rows (period_end 2215, scheduled events) say nothing about freshness
    mt=None
    try: mt=(today-_dt.date.fromisoformat(e['mtime'][:10])).days
    except Exception: pass
    try: mt=min(mt if mt is not None else 1<<30,(today-_dt.date.fromtimestamp(_checked_mtime((e['path'] if os.path.isabs(str(e['path'])) else os.path.join(os.path.dirname(R),e['path']))+'.checked'))).days)   # builder ran OK with nothing new (11-25: meta paths are relative here; resolved only at line ~188, so .checked was never read)
    except Exception: pass
    e['age_days']=age if age is not None else mt
    if e.get('missing'):
        fm=state.setdefault(e['name'],time.strftime('%Y-%m-%d'));e['missing_since']=fm
        try: e['age_days']=(today-_dt.date.fromisoformat(fm)).days
        except Exception: pass
    else: state.pop(e['name'],None)
    _cad=str(e.get('cadence') or '').lower()
    _fs=_FWD.get(e['name'])
    if _fs:   # forward_schedule (quantum-data 12-17 pv0): a pure-function table stops changing by design; age = store frontier.json `frontier`, limit = registry max_age_s
        e['age_days']=round((time.time()-_fs[0])/86400,1);e['stale']=bool(_open_age(_fs[0],time.time())>_fs[1])   # openbb 12-19: no input lands on weekends/holidays
        e['frozen']=False;continue
    e['stale']=None if ma is None or _cad.startswith('static') or (not _cad and _re.match(r'(none|static|one-off|frozen)',str(e.get('refresh') or '').lower())) else bool((mt if mt is not None else (age or 0))>ma)   # frozen never ages stale
    _hb=_beat(e['name'])
    if _hb: e['stale']=not _hb[0]
    r=str(e.get('refresh') or '').lower()
    e['frozen']=_cad.startswith('static') or (not _cad and bool(_re.match(r'(none|static|one-off|frozen)',r)))
OVF=("⛔ OVERFLOW MOUNT: /mnt/overflow (NAS volume2) is NOT mounted fleet-wide (2026-10-23: server6, gpu1, gpu2, gpu4 no mount; "
     "server3 mounted). On a pod/host without it, a path (or a symlink into it) resolves to nothing and a glob returns EMPTY, silently. "
     "k8s fix (cluster ruling 2026-10-23): hostPath a SUBDIRECTORY that exists only when volume2 is up, type: Directory (NOT DirectoryOrCreate, "
     "which masks the missing mount), plus nodeAffinity kubernetes.io/hostname NotIn [server6,gpu1,gpu2,gpu3,gpu4]. Assert row count > 0 after reading.")
def _loc(p):
    p=str(p)
    for pre,t in (('/mnt/nas/','NAS'),('/mnt/overflow/','NAS overflow (volume2)'),('/mnt/store/','server5 local ZFS'),('/mnt/server5/','server5 local ZFS'),('/mnt/server6','server6 sdc_pool'),('/fast','NVMe'),('/tmp','tmp')):
        if p.startswith(pre): return t
    return 'other'
for e in out:
    if e.get('path') and not os.path.isabs(str(e['path'])) and os.path.exists(os.path.join(os.path.dirname(R),e['path'])):
        e['path']=os.path.join(os.path.dirname(R),e['path'])  # meta 'refdata/x.parquet' -> absolute: consumers do Path(path).exists() with no base (tradedesk-10, 10-31)
    e['location_tier']=_loc(e.get('path'))
    if str(e.get('path','')).startswith('/mnt/overflow') and 'OVERFLOW MOUNT' not in str(e.get('traps','')):
        e['traps']=(str(e.get('traps') or '')+' ' if e.get('traps') else '')+OVF
    e['status']='MISSING' if e.get('missing') else 'UNREACHABLE' if 'unreachable' in str(e.get('checked_on') or '') else (('HELD' if e.get('held') else 'STALE') if e.get('stale') else 'OK')   # held = owner's refresh deliberately paused (meta 'held': reason)
    # expected_from (ISO, with offset): a registered producer that has not written its first file yet is PENDING, not MISSING, until that instant (thread-quantum-lab-7 11-21)
    if e['status']=='MISSING' and e.get('expected_from') and _dt.datetime.now(_dt.timezone.utc)<_dt.datetime.fromisoformat(e['expected_from']): e['status']='HELD'; e['held']='pending first file, expected from '+e['expected_from']
    # ⛔ NO CADENCE IS NOT "FROZEN" (quantum-data 11-15): the default refresh 'none/unspecified' matched the frozen regex, so 48
    # datasets nobody had judged read OK — crypto_*_from_minutes sat 5 weeks stale that way. Unregistered is its own status.
    if e['status']=='OK' and not e.get('cadence') and str(e.get('refresh'))=='none/unspecified': e['status']='UNREGISTERED'
    if e['status']=='OK' and str(e.get('cadence') or '').upper().startswith('STATIC-QUARANTINE'): e['status']='QUARANTINE'
_u=os.path.join(R,'usage.json');_u=_j.load(open(_u))['datasets'] if os.path.exists(_u) else {}
for e in out:   # who reads it: git grep of tradedesk project code, rebuilt nightly by watchdog.py usage
    e['used_by']=['%s(%s)'%(x['project'],x['thread'] or '-') for x in _u.get(e['name'],[])]
st=[{k:e.get(k) for k in ('name','status','cadence','stale','frozen','missing_since','age_days','upstream','owner','path','location_tier','bytes','rows','min','max','mtime','refresh','consumers','used_by','description','builder','traps')} for e in out]
def _aw(p,w):
    """atomic write: readers (replay, live_step) never see a partial file (tradedesk-10, 2026-10-26)"""
    with open(p+'.part%d'%os.getpid(),'w') as f: w(f)
    os.replace(p+'.part%d'%os.getpid(),p)
_aw(_st,lambda f:_j.dump(state,f))
_aw(os.path.join(R,'status.json'),lambda f:json.dump({'generated':time.strftime('%Y-%m-%dT%H:%M:%S'),'count':len(st),'total_bytes':sum(x['bytes'] or 0 for x in st),'by_status':{k:sum(1 for x in st if x['status']==k) for k in ('OK','STALE','HELD','MISSING','UNREGISTERED','QUARANTINE')},'datasets':st},f,indent=1))
# node_cache.json: datasets flagged "node_cache": true in meta.json/external.json, for the once-a-day per-node
# fill into /var/lib/tradedesk-cache (10-29 NAS metadata-IOPS fix; filler owned outside this repo).
_aw(os.path.join(R,'node_cache.json'),lambda f:json.dump({'generated':time.strftime('%Y-%m-%dT%H:%M:%S'),'datasets':[{k:(os.path.join(os.path.dirname(R),e[k]) if k=='path' and e.get(k) and not os.path.isabs(e[k]) else e.get(k)) for k in ('name','path','bytes','mtime','refresh','location_tier')} for e in out if e.get('node_cache')],'extra':json.load(open(os.path.join(R,'node_cache_extra.json'))) if os.path.exists(os.path.join(R,'node_cache_extra.json')) else {}},f,indent=1))
_aw(os.path.join(R,'catalog.json'),lambda f:json.dump({'generated':time.strftime('%Y-%m-%dT%H:%M:%S'),'datasets':out},f,indent=1))
print(len(out),'datasets',round(sum(x.get('bytes',0) for x in out)/1e9,1),'GB')
