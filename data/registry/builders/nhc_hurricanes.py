#!/usr/bin/env python3
"""NHC via apis hurricane-tracker -> refdata/nhc_{outlook,active,storms,tracks}_vintages.parquet (all append-only via u.merge; a changed value lands as a NEW row).
outlook: available_at = NHC `issued` (exact). active: available_at = advisory stamp field if present else capture time (INFERRED). storms/tracks (HURDAT2 best track, revised after the fact):
available_at = first-seen capture time (INFERRED, the vendor gives no revision date); a later revision of a storm/track row appends a new row with a later available_at.
Modes: backfill (all storms 1851+ and tracks, once) | poll (active+outlook) | daily (poll + HURDAT refresh of last 2 seasons, then ensures detached 30-min poller, pidfile /tmp/nhc_hurricanes.pid) | loop."""
import sys,os,time,json,subprocess,pandas as pd,_apis_util as u
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/nhc_%s_vintages.parquet';PID='/tmp/nhc_hurricanes.pid'
def flat(items):
    df=pd.DataFrame(items)
    for c in df.columns:
        if df[c].map(lambda x:isinstance(x,(list,dict))).any():df[c]=df[c].map(lambda x:json.dumps(x,sort_keys=True) if isinstance(x,(list,dict)) else x)
    return df
def now():return pd.Timestamp.now(tz='UTC').floor('s')
def poll():
    out=[]
    r=u.call('hurricane-tracker',{'mode':'outlook'},tries=2)
    if r and r['items']:
        df=flat(r['items']);df['available_at']=pd.to_datetime(df['issued'],utc=True);out.append('outlook %s'%u.merge(D%'outlook',df,False))
    else:out.append('outlook fail' if r is None else 'outlook none')
    r=u.call('hurricane-tracker',{'mode':'active'},tries=2)
    if r and r['items']:
        df=flat(r['items']);ac=[c for c in df.columns if c.lower() in('advisorytime','lastupdate','updated','issued','time','advisorydate')]
        df['available_at']=pd.to_datetime(df[ac[0]],utc=True,errors='coerce').fillna(now()) if ac else now()
        out.append('active %d %s'%(len(df),u.merge(D%'active',df,False)))
    else:
        out.append('active fail' if r is None else 'active 0')
        if r is not None:open(D%'active'+'.checked','a').close();os.utime(D%'active'+'.checked')  # no active storms is a successful poll: keeps nhc_active_vintages from reading STALE off-season
    return ' | '.join(out)
FAILS=0
def hurdat(y0,y1,back):
    global FAILS
    n=ns=nt=0
    for basin in('atlantic','pacific'):
        y=max(y0,1851 if basin=='atlantic' else 1949)
        while y<=y1:
            r=u.call('hurricane-tracker',{'mode':'storms','basins':[basin],'fromYear':y,'toYear':y,'maxItems':500,'sort':'newest'},tries=3)
            if r is None:print('storms fail',basin,y,flush=True);FAILS+=1;y+=1;continue
            its=r['items']
            if its:
                df=flat(its);df['available_at']=now();ns=u.merge(D%'storms',df,back)
                ids=[i['stormId'] for i in its]
                for k in range(0,len(ids),4):
                    t=u.call('hurricane-tracker',{'mode':'track','stormIds':','.join(ids[k:k+4]),'maxItems':500},tries=3)
                    if t is None:print('track fail',ids[k:k+4],flush=True);FAILS+=1;continue
                    if t['truncated']:  # fall back one storm per call
                        for s in ids[k:k+4]:
                            t1=u.call('hurricane-tracker',{'mode':'track','stormIds':s,'maxItems':500},tries=3)
                            if t1 and t1['items']:
                                d1=flat(t1['items']);d1['available_at']=now();nt=u.merge(D%'tracks',d1,back)
                                if t1['truncated']:print('TRUNC track',s,flush=True)
                        continue
                    if t['items']:
                        d1=flat(t['items']);d1['available_at']=now();nt=u.merge(D%'tracks',d1,back)
                n+=len(its)
            if basin=='atlantic' and y%10==0:print(basin,y,'storms',n,ns,'tracks',nt,flush=True)
            y+=1
    return 'hurdat storms_seen %d storms_total %s tracks_total %s'%(n,ns,nt)
mode=sys.argv[1] if len(sys.argv)>1 else 'poll'
if mode=='backfill':
    print(hurdat(1851,pd.Timestamp.now().year,True));sys.exit()
if mode=='loop':
    open(PID,'w').write(str(os.getpid()));last=0
    while True:
        try:poll()
        except Exception:pass
        time.sleep(1800)
print(poll())
if mode=='daily':
    y=pd.Timestamp.now().year;h=hurdat(y-1,y,False);print(h)
    if FAILS==0 and 'storms_seen 0 ' not in h:   # ran OK, nothing new: tells build_catalog storms/tracks are current though mtime is old
        for k in('storms','tracks'):open(D%k+'.checked','a').close();os.utime(D%k+'.checked')
    try:
        pid=int(open(PID).read());ok='nhc_hurricanes.py' in open(f'/proc/{pid}/cmdline').read()
    except Exception:ok=False
    if not ok:subprocess.Popen(['nice','-n','19',sys.executable,os.path.abspath(__file__),'loop'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
