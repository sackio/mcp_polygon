#!/usr/bin/env python3
"""psps_events_v1: PG&E + SCE PSPS post-event reports filed with the CPUC (ESRB-8), one row per event.
Source: CPUC post-event page + its 2017-2023 archive page. BVES/Liberty/SDG&E/PacifiCorp dropped; post-season reports dropped.
An Amendment PDF (amended tables) overrides the original's parsed fields where it yields a value.
Text via pdftotext -layout (host binary, else docker minidocks/poppler). Fields are HEURISTIC parses of free-form reports:
first_notice_at = earliest datetime in the notification timeline whose row mentions customers (not partners/governments),
falling back to narrative sentences ("began notifying customers ... at 2:00 p.m."); null + parse_ok=False if no time found,
never guessed. Times are Pacific local -> UTC.
Usage: psps_events.py  -> data/refdata/psps_events_v1.parquet"""
import re,os,sys,json,html,time,hashlib,shutil,subprocess,urllib.request,datetime as dt
import pandas as pd
from zoneinfo import ZoneInfo
W='/tmp/claude-1000/psps';PDF=W+'/pdf';OUT='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/psps_events_v1.parquet'
PAGES=['https://www.cpuc.ca.gov/consumer-support/psps/utility-company-psps-reports-post-event-and-post-season',
       'https://www.cpuc.ca.gov/consumer-support/psps/utility-company-psps-reports-post-event-and-post-season/archived-psps-post-event-reports-2017-2023']
PT=ZoneInfo('America/Los_Angeles');UA={'User-Agent':'Mozilla/5.0'}
COUNTIES=['Alameda','Alpine','Amador','Butte','Calaveras','Colusa','Contra Costa','Del Norte','El Dorado','Fresno','Glenn','Humboldt','Imperial','Inyo','Kern','Kings','Lake','Lassen','Los Angeles','Madera','Marin','Mariposa','Mendocino','Merced','Modoc','Mono','Monterey','Napa','Nevada','Orange','Placer','Plumas','Riverside','Sacramento','San Benito','San Bernardino','San Diego','San Francisco','San Joaquin','San Luis Obispo','San Mateo','Santa Barbara','Santa Clara','Santa Cruz','Shasta','Sierra','Siskiyou','Solano','Sonoma','Stanislaus','Sutter','Tehama','Trinity','Tulare','Tuolumne','Ventura','Yolo','Yuba']
MON='(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)[a-z]*\\.?'
def get(u):
    with urllib.request.urlopen(urllib.request.Request(u,headers=UA),timeout=60) as x:return x.read(),x.headers.get('Last-Modified')
def links():
    out=[]
    for src,pg in zip(('main','archive'),PAGES):
        h=get(pg)[0].decode('utf-8','ignore');sec=None
        for m in re.finditer(r'<(h4|h5)[^>]*>(.*?)</\1>|<p[^>]*>(.*?)</p>',h,re.S):
            if m.group(1)=='h4':sec=html.unescape(re.sub('<[^>]+>','',m.group(2))).strip();continue
            if m.group(1):continue
            prim=None
            for u,t in re.findall(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>',m.group(3),re.S):
                t=html.unescape(re.sub('<[^>]+>','',t)).strip()
                if not u.lower().split('?')[0].endswith('.pdf'):continue
                s=(u+' '+t).lower()
                if re.search(r'post-season|postsr|pre-season|preseason|presr',s):continue
                if re.search(r'bves|bear valley|liberty|sdg|san diego|pacificorp|pacific power',s):continue
                ut='SCE' if re.search(r'sce|edison',s) and not re.search(r'pge|pg&e|pacific gas',s) else 'PG&E'
                am='amend' in s
                full=u if u.startswith('http') else 'https://www.cpuc.ca.gov'+u
                r=dict(utility=ut,url=full,link_text=t,section=sec,amendment=am,primary_url=(prim or {}).get('url') if am else None)
                if not am:prim=r
                out.append(r)
    seen=set();res=[]
    for r in out:
        if r['url'] not in seen:seen.add(r['url']);res.append(r)
    return res
def fetch(rs):
    os.makedirs(PDF,exist_ok=True)
    for r in rs:
        f=PDF+'/'+hashlib.md5(r['url'].encode()).hexdigest()[:10];r['file']=f
        if not os.path.exists(f+'.pdf'):
            try:b,lm=get(r['url']);open(f+'.pdf','wb').write(b);r['last_modified']=lm
            except Exception as e:r['fetch_err']=str(e)[:200]
            time.sleep(0.3)
        if not r.get('last_modified') and not r.get('fetch_err'):
            try:
                with urllib.request.urlopen(urllib.request.Request(r['url'],headers=UA,method='HEAD'),timeout=30) as x:r['last_modified']=x.headers.get('Last-Modified')
            except Exception:pass
    todo=[r['file']+'.pdf' for r in rs if os.path.exists(r['file']+'.pdf') and not os.path.exists(r['file']+'.txt') and open(r['file']+'.pdf','rb').read(4)==b'%PDF']
    if not todo:return
    if shutil.which('pdftotext'):
        for p in todo:subprocess.run(['pdftotext','-layout',p,p[:-4]+'.txt'],stderr=subprocess.DEVNULL)
    else:
        subprocess.run(['docker','run','--rm','-u',str(os.getuid()),'-v',PDF+':/d','-w','/d','--entrypoint','sh','minidocks/poppler:latest','-c',
            ' '.join(f'pdftotext -layout {os.path.basename(p)} {os.path.basename(p)[:-4]}.txt 2>/dev/null;' for p in todo)])
def mk(y,mo,d,h,mi,ap=None):
    y=int(y);y=y+2000 if y<100 else y;h=int(h)
    if ap:h=h%12+(12 if ap.lower()=='p' else 0)
    try:return pd.Timestamp(dt.datetime(y,int(mo),int(d),h,int(mi),tzinfo=PT)).tz_convert('UTC')
    except Exception:return None
def section(t,starts,ends,skip_toc=True):
    for s in starts:
        ms=[m.start() for m in re.finditer(s,t)]
        if skip_toc:ms=[i for i in ms if not re.search(r'(\.{5,}|_{5,}|\s\d{1,3}\s*$)',t[t.rfind('\n',0,i+1)+1:t.find('\n',i+2) if t.find('\n',i+2)>0 else len(t)])]
        if ms:
            i=ms[0];j=min([m.start() for e in ends for m in re.finditer(e,t[i+200:])]+[60000]);return t[i:i+200+j]
    return ''
CUST=re.compile(r'customer|account holder|residential|medical baseline|mbl\b',re.I);PSP=re.compile(r'public safety partner|government|tribal|\bccas?\b|cal ?oes|agenc|critical facilit|first responder|\bpsps?\b partner',re.I)
DATE=re.compile(r'(?<![\d/])(\d{1,2})/(\d{1,2})/(\d{4}|\d{2})(?![\d/])');TIME=re.compile(r'(?<![\d:/])(\d{1,2}):(\d{2})(?:\s*([ap])\.?m\.?)?(?![\d:])',re.I)
def dts(reg):
    """(ts,line) for each date cell paired with a time on the same line just after it, or in the same column on the next/previous line."""
    L=reg.split('\n');out=[]
    for k,ln in enumerate(L):
        for m in DATE.finditer(ln):
            y=int(m.group(3));y=y+2000 if y<100 else y
            if not 2017<=y<=2027:continue
            tm=TIME.match(ln[m.end():].lstrip()) if ln[m.end():m.end()+3].strip()=='' or ln[m.end():].lstrip()[:1].isdigit() else None
            if tm is None:
                for kk in (k+1,k-1):
                    if 0<=kk<len(L):
                        for t2 in TIME.finditer(L[kk]):
                            if t2.start()<m.end()+4 and t2.end()>m.start()-4:tm=t2;break
                    if tm:break
            if tm is None:continue
            ts=mk(y,m.group(1),m.group(2),tm.group(1),tm.group(2),tm.group(3))
            if ts is not None:out.append((ts,k))
    return out,L
def audience(L,k):
    for kk in (k,k-1,k+1,k-2,k+2):
        if 0<=kk<len(L):
            c,p=CUST.search(L[kk]),PSP.search(L[kk])
            if c and not p:return 'customer'
            if p and not c:return 'partner'
    return None
def regions(t,pat,n=300,stop=None):
    """every occurrence of pat -> the next n lines, cut at the first later line matching stop (so a TOC hit yields ~nothing)"""
    L=t.split('\n');idx=[k for k,ln in enumerate(L) if re.search(pat,ln)];out=[]
    for k in idx:
        seg=L[k:k+n]
        if stop:
            for j in range(1,len(seg)):
                if re.search(stop,seg[j]):seg=seg[:j];break
        out.append('\n'.join(seg))
    return out
NSTOP=r'(?i)^\s*(section 0?6\b|section 6\b|section 5\.3|section 0?[3478]\b|section [3478][ .:\-–]|table \d+[a-z]?:? *(positive|breakdown)|positive (or affirmative )?notification)'
DSTOP=r'(?i)^\s*(section 0?[4-9]\b|section [4-9][ .:\-–]|section 0?5|notification timeline|table \d+[a-z]?:? *notif)' 
def event_window(label,url):
    """(start,end) dates from the CPUC link text ('Oct. 23-25, 2019', 'September 12, 2026', 'July 22-23, 2022') or the filename."""
    for s in (label,url.rsplit('/',1)[-1].replace('-',' ').replace('_',' ')):
        m=re.search(r'('+MON+r')\s*(\d{1,2})(?:\s*(?:-|–|through|to|and)\s*(?:('+MON+r')\s*)?(\d{1,2}))?,?\s*(20[12]\d)',s,re.I)
        if m:
            try:
                st=pd.Timestamp(f"{m.group(1)[:3]} {m.group(2)} {m.group(5)}")
                en=pd.Timestamp(f"{(m.group(3) or m.group(1))[:3]} {m.group(4)} {m.group(5)}") if m.group(4) else st
                if en<st:en=en+pd.DateOffset(years=1)
                return st.date(),en.date()
            except Exception:pass
    return None,None
def inwin(ts,w,before,after):
    if w[0] is None:return True
    d=ts.tz_convert(PT).date();return w[0]-dt.timedelta(days=before)<=d<=w[1]+dt.timedelta(days=after)
def notices(t,w):
    """earliest CUSTOMER-audience notice datetime in any notification-timeline table, within [event start-10d, event end+3d];
    then narrative sentences ('began notifying customers ... October 7 at 2:00 p.m.'). first_notice_any_at = any audience."""
    cust=[];anyn=[]
    for reg in regions(t,r'(?i)notification timeline|timeline of notifications|notification type',300,NSTOP):
        pts,L=dts(reg)
        for ts,k in pts:
            if not inwin(ts,w,10,3):continue
            anyn.append(ts)
            if audience(L,k)=='customer':cust.append(ts)
    src='table'
    if not cust:
        flat=' '.join(t.split());src='narrative'
        for s in re.split(r'(?<=[.;])\s',flat):
            if not(re.search(r'(?i)notif',s) and CUST.search(s)) or PSP.search(s):continue
            for m in re.finditer(r'('+MON+r')\s+(\d{1,2}),?\s*(\d{4})?,?\s*(?:at|,)?\s*(?:approximately\s*)?(\d{1,2}):(\d{2})\s*([ap])\.?m',s,re.I):
                mo=pd.Timestamp(m.group(1)[:3]+' 1 2000').month;y=m.group(3) or YEAR[0]
                if not y:continue
                ts=mk(y,mo,m.group(2),m.group(4),m.group(5),m.group(6))
                if ts is not None and inwin(ts,w,10,3):cust.append(ts)
    if not cust:
        # SCE 2019-2023 narrative: 'SCE sent notifications to public safety partners at 3:07 pm ... and customers at 8:29 pm'; the date is the
        # nearest preceding 'Month D' in the text (same paragraph, <=1500 chars back)
        flat=' '.join(t.split())
        for m in re.finditer(r'(?i)\bcustomers\b[^.;]{0,70}?\bat\s*(?:approximately\s*)?(\d{1,2}):(\d{2})\s*([ap])\.?m',flat):
            if not re.search(r'(?i)notif',flat[max(0,m.start()-200):m.end()]):continue
            ds=list(re.finditer(r'('+MON+r')\s+(\d{1,2})(?:,?\s*(20[12]\d))?',flat[max(0,m.start()-1500):m.start()]))
            if not ds:continue
            dm=ds[-1];y=dm.group(3) or YEAR[0]
            if not y:continue
            try:mo=pd.Timestamp(dm.group(1)[:3]+' 1 2000').month
            except Exception:continue
            ts=mk(y,mo,dm.group(2),m.group(1),m.group(2),m.group(3))
            if ts is not None and inwin(ts,w,10,3):cust.append(ts);src='narrative'
    return (min(cust) if cust else None),(min(anyn) if anyn else None),(src if cust else None)
YEAR=[None]
def deen(t,w):
    """earliest datetime in a de-energization table (rows under a 'De-energization Date/Time' header or Section 3) within [start-2d, end+2d]."""
    ts=[];txt=''
    for reg in regions(t,r'(?i)de-?energi[sz]ation\s*(date|time)|de-?energi[sz]ed time|section 0?3\b',150,DSTOP):
        pts,L=dts(reg);good=[(x,k) for x,k in pts if inwin(x,w,2,2)]
        ts+=[x for x,_ in good];txt+='\n'.join('\n'.join(L[max(0,k-2):k+3]) for _,k in good)+'\n'
    return (min(ts) if ts else None),txt
def customers(t):
    """event total, by phrase priority; a redline amendment renders 'approximately 177,000 178,800' -> the LAST number is the amended one"""
    flat=' '.join(t.split());N=r'([\d,]{2,}(?:\s+[\d,]{2,})?)'
    V=r'\s+(?:unique\s+)?customers\s+(?:were\s+|was\s+|being\s+)?(?:de-?energi[sz]ed|impacted|lost power)(?!\s+but)'
    for p in [r'(?:in total|a total of|ultimately)[^.;]{0,40}?'+N+V,
              r'de-?energi[sz]ed (?:a total of |approximately |about |~)?'+N+r'\s+(?:unique\s+)?customers',
              r'limit(?:ed)? de-?energi[sz]ation to (?:approximately )?'+N+r'\s+customers',
              r'(?:approximately |about )?'+N+V]:
        m=re.search(p,flat,re.I)
        if m:
            try:
                v=int(m.group(1).split()[-1].replace(',',''))
                return v if v<=1_500_000 else None  # largest PSPS on record ~0.94M (PG&E Oct 2019)
            except ValueError:pass
    return None
def filed(t):
    head=' '.join(t[:4000].split())
    m=re.search(r'('+MON+r')\s+(\d{1,2}),\s*(20\d\d)',head)
    if m:
        try:return pd.Timestamp(f"{m.group(1)[:3]} {m.group(2)} {m.group(3)}").date()
        except Exception:return None
def parse(r):
    p=r['file']+'.txt'
    if not os.path.exists(p):return dict(parse_err=r.get('fetch_err') or 'no text (dead link or not a PDF)')
    t=open(p,errors='ignore').read()
    ym=re.search(r'(20[12]\d)',r['link_text']+' '+r['url']);YEAR[0]=ym.group(1) if ym else None
    w=event_window(r['link_text'],r['url'])
    fn,fa,src=notices(t,w);de,reg=deen(t,w)
    cty=sorted({c for c in COUNTIES if re.search(r'\b'+c+r'\b',reg)}) if reg else []
    nc=re.search(r'(?i)across (\d+|one|two|three|four|five|six|seven|eight|nine|ten) count',t)
    return dict(event_start=w[0],event_end=w[1],first_notice_at=fn,first_notice_any_at=fa,notice_source=src,first_deenergized_at=de,customers_deenergized=customers(t),
                counties_in_deen_rows=';'.join(cty) or None,n_counties_text=nc.group(1) if nc else None,report_filed_date=filed(t),text_chars=len(t))
def main():
    rs=links();fetch(rs);rows=[]
    am={r['primary_url']:r for r in rs if r['amendment'] and r['primary_url']}
    for r in rs:
        if r['amendment']:continue
        d=dict(utility=r['utility'],event_label=r['link_text'],report_url=r['url'],report_file=r['url'].rsplit('/',1)[-1],page_section=r['section'],
               report_last_modified=r.get('last_modified'));d.update(parse(r))
        a=am.get(r['url']);d['amendment_url']=a['url'] if a else None
        if a:
            pa=parse(a)
            for k in ('first_notice_at','first_notice_any_at','first_deenergized_at','customers_deenergized','counties_in_deen_rows'):
                if pa.get(k) is not None and not(isinstance(pa.get(k),float) and pd.isna(pa[k])):d[k]=pa[k];d.setdefault('amended_fields',[]).append(k)
            d['amended_fields']=';'.join(d.get('amended_fields',[])) or None
        rows.append(d)
    df=pd.DataFrame(rows)
    df['report_last_modified']=pd.to_datetime(df['report_last_modified'],utc=True,errors='coerce')
    for c in ('first_notice_at','first_notice_any_at','first_deenergized_at'):df[c]=pd.to_datetime(df[c],utc=True)
    df['report_filed_date']=pd.to_datetime(df['report_filed_date'])
    ew=[event_window(a,b) for a,b in zip(df.event_label,df.report_url)]
    df['event_start']=pd.to_datetime([w[0] for w in ew]);df['event_end']=pd.to_datetime([w[1] for w in ew])
    df['report_posted_at']=df['report_last_modified']
    df['parse_ok']=df['first_notice_at'].notna()
    df['available_at']=df['first_notice_at']
    df['customers_deenergized']=df['customers_deenergized'].astype('Int64')
    df['captured_at']=pd.Timestamp.now(tz='UTC')
    df=df.sort_values(['first_deenergized_at','utility'],na_position='last').reset_index(drop=True)
    df.to_parquet(OUT+'.tmp',index=False);os.replace(OUT+'.tmp',OUT)
    print('rows',len(df),'parse_ok',int(df.parse_ok.sum()),'table',int((df.notice_source=='table').sum()),'deen',int(df.first_deenergized_at.notna().sum()),
          'cust',int(df.customers_deenergized.notna().sum()),'dead',int(df.get('parse_err',pd.Series(dtype=object)).notna().sum()),df.groupby('utility').size().to_dict())
if __name__=='__main__':main()
