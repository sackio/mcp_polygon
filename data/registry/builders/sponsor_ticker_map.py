"""Sponsor/applicant NAME -> US issuer ticker map -> refdata/sponsor_ticker_map.parquet.
Names: clinicaltrials_studies.sponsor + openfda_drug_submissions.sponsor_name (distinct). Issuers: ticker_reference_us active CS/ADRC/ADRP/ADRR
(names as Massive reports them). Normalisation: upper, & -> AND, punctuation off, corporate suffix/share-class tokens dropped.
match_type: exact_norm (high) | sponsor_startswith_issuer (medium if issuer name >=2 tokens, LOW if single-token issuer name; sponsor = issuer name + more words, e.g. legal entity/subsidiary; sponsors containing institution words (UNIVERSITY, HOSPITAL, FOUNDATION...) are skipped for single-token issuers). Use confidence>=medium for trading.
Columns: source (ct|fda), source_name, name_norm, ticker, cik, issuer_name, match_type, confidence, n_candidates (>1 => ambiguous; share classes
share a cik), matched_on (build date).
CAVEATS: current issuer list (not point-in-time; delisted/renamed issuers and pre-rename sponsors do not match); no fuzzy matching, so
non-issuer sponsors (universities, private cos) are absent by design; subsidiaries with different names (e.g. Genentech->Roche) do not match."""
import os,re,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
STOP=set('INC INCORPORATED CORP CORPORATION CO COMPANY LTD LIMITED PLC LLC LP LLP HOLDINGS HOLDING GROUP SA NV AG SE THE CLASS COMMON STOCK ORDINARY SHARES SHARE ADS ADR DEPOSITARY NEW DE CV SAB OF'.split())
INST=set('FOUNDATION UNIVERSITY HOSPITAL INSTITUTE ASSOCIATION SOCIETY COLLEGE SCHOOL CENTER CENTRE CLINIC CLINICS MEDICAL ACADEMY NATIONAL MINISTRY DEPARTMENT COMMITTEE COUNCIL HEALTH'.split())
ABBR={'PHARMS':'PHARMACEUTICALS','PHARM':'PHARMACEUTICALS','PHARMA':'PHARMACEUTICALS','HLTHCARE':'HEALTHCARE','HLTH':'HEALTH','LABS':'LABORATORIES','LAB':'LABORATORIES','INDS':'INDUSTRIES','INTL':'INTERNATIONAL','THERAP':'THERAPEUTICS','THERAPS':'THERAPEUTICS','BIOPHARMA':'BIOPHARMACEUTICALS','TECH':'TECHNOLOGIES','LABS':'LABORATORIES','USA':''}
def norm(s):
    s=str(s).upper().replace('&',' AND ');s=s.replace('AMERICAN DEPOSITARY SHARES',' ').replace('AMERICAN DEPOSITARY RECEIPTS',' ');s=re.sub(r"[^A-Z0-9 ]"," ",s)
    t=[ABBR.get(w,w) for w in s.split()];t=[w for w in t if w and w not in STOP and w not in('A','B','C')]
    return ' '.join(t)
iss=pd.read_parquet(R+'ticker_reference_us.parquet')
iss=iss[iss.active&iss.type.isin(['CS','ADRC','ADRP','ADRR'])&iss.name.notna()].copy()
iss['n']=iss.name.map(norm);iss=iss[iss.n.str.len()>=3]
by=iss.groupby('n')
ct=pd.read_parquet(R+'clinicaltrials_studies.parquet',columns=['sponsor']).sponsor.dropna().drop_duplicates()
fd=pd.read_parquet(R+'openfda_drug_submissions.parquet',columns=['sponsor_name']).sponsor_name.dropna().drop_duplicates()
dv=pd.read_parquet(R+'openfda_device_510k.parquet',columns=['applicant']).applicant.dropna().drop_duplicates()
names=pd.concat([pd.DataFrame({'source':'ct','source_name':ct}),pd.DataFrame({'source':'fda','source_name':fd}),pd.DataFrame({'source':'device','source_name':dv})],ignore_index=True)
names['name_norm']=names.source_name.map(norm)
names=names[names.name_norm.str.len()>=3]
idx={n:g for n,g in by}
keys=sorted(idx,key=len,reverse=True)
out=[]
first={}
for n in keys:first.setdefault(n.split()[0],[]).append(n)
for r in names.itertuples(index=False):
    n=r.name_norm
    if n in idx:
        g=idx[n];mt,cf='exact_norm','high'
    else:
        g=None;mt=cf=None
        toks=n.split()
        for k in range(len(toks)-1,0,-1):   # longest issuer-name prefix of the sponsor
            p=' '.join(toks[:k])
            if p in idx and len(p)>=5:
                if k==1 and (set(toks)&INST):break
                g=idx[p];mt,cf='sponsor_startswith_issuer','low' if k==1 else 'medium';break
    if g is None:continue
    for t in g.itertuples(index=False):
        out.append((r.source,r.source_name,n,t.ticker,t.cik,t.name,mt,cf,len(g)))
# curated subsidiary/alias -> parent ticker (name-token prefix on normalised names; tickers validated against active issuer list)
AL='''MEDTRONIC:MDT|COVIDIEN:MDT|ABBOTT:ABT|ST JUDE:ABT|ALERE:ABT|BOSTON SCIENTIFIC:BSX|STRYKER:SYK|BECTON DICKINSON:BDX|BARD:BDX|CR BARD:BDX|ZIMMER:ZBH|BIOMET:ZBH|EDWARDS LIFESCIENCES:EW|INTUITIVE SURGICAL:ISRG|DEXCOM:DXCM|INSULET:PODD|RESMED:RMD|HOLOGIC:HOLX|ALIGN TECHNOLOGY:ALGN|BAXTER:BAX|HILL ROM:BAX|GE HEALTHCARE:GEHC|GENERAL ELECTRIC:GE|PHILIPS:PHG|KONINKLIJKE PHILIPS:PHG|SIEMENS HEALTHCARE:SIEGY|SIEMENS HEALTHINEERS:SIEGY|SMITH NEPHEW:SNN|TELEFLEX:TFX|ARTHREX:ZBH|GLOBUS MEDICAL:GMED|NUVASIVE:GMED|ICU MEDICAL:ICUI|MASIMO:MASI|NATUS:NTUS|HOLOGIC:HOLX|IRHYTHM:IRTC|TANDEM DIABETES:TNDM|ABIOMED:JNJ|ETHICON:JNJ|DEPUY:JNJ|OLYMPUS:OCPNY|HOYA:HOCPY|CONMED:CNMD|INTEGRA LIFESCIENCES:IART|MERIT MEDICAL:MMSI|ORTHOFIX:OFIX|LIVANOVA:LIVN|NEVRO:NVRO|PENUMBRA:PEN|SHOCKWAVE:JNJ|INSPIRE MEDICAL:INSP|TRANSMEDICS:TMDX|AXONICS:BSX|HOSPIRA:PFE|WYETH:PFE|PFIZER:PFE|SEAGEN:PFE|ARRAY BIOPHARMA:PFE|JANSSEN:JNJ|ACTELION:JNJ|MERCK SHARP DOHME:MRK|SCHERING:MRK|ORGANON:OGN|GENENTECH:RHHBY|ROCHE:RHHBY|CHUGAI:CHGCY|SANOFI:SNY|GENZYME:SNY|AVENTIS:SNY|NOVARTIS:NVS|SANDOZ:SDZNY|ALCON:ALC|ABBVIE:ABBV|ALLERGAN:ABBV|PHARMACYCLICS:ABBV|ELI LILLY:LLY|LILLY:LLY|BRISTOL MYERS SQUIBB:BMY|CELGENE:BMY|JUNO:BMY|GLAXOSMITHKLINE:GSK|VIIV:GSK|ASTRAZENECA:AZN|MEDIMMUNE:AZN|ALEXION:AZN|KITE PHARMA:GILD|TAKEDA:TAK|SHIRE:TAK|BAXALTA:TAK|BAYER:BAYRY|NOVO NORDISK:NVO|MYLAN:VTRS|VIATRIS:VTRS|MEDA PHARMA:VTRS|TEVA:TEVA|WATSON:TEVA|ACTAVIS:TEVA|BARR LABORATORIES:TEVA|HORIZON:AMGN|ONYX:AMGN|BAUSCH:BHC|SALIX:BHC|VALEANT:BHC|PAR PHARMACEUTICAL:ENDP|ENDO:ENDP|HIKMA:HKMPY|WEST WARD:HKMPY|FRESENIUS KABI:FSNUY|AMNEAL:AMRX|IMPAX:AMRX|ANI PHARMACEUTICALS:ANIP|SUN PHARMACEUTICAL:SMPNY|SUN PHARMACEUTICALS:SMPNY|DR REDDYS:RDY|ASTELLAS:ALPMY|ASTELLAS PHARMA:ALPMY|EISAI:ESALY|DAIICHI SANKYO:DSNKY|OTSUKA:OTSKY|LUNDBECK:HLUYY|IPSEN:IPSEY|UCB:UCBJY|PERRIGO:PRGO|PADAGIS:PDGO|OCULAR:OCUL|BIOGEN:BIIB|REGENERON:REGN|VERTEX:VRTX|AMGEN:AMGN|GILEAD:GILD|INCYTE:INCY|JAZZ:JAZZ|GW PHARMACEUTICALS:JAZZ|ALKERMES:ALKS|BEIGENE:ONC|BEONE:ONC|SPECGX:MNK|MALLINCKRODT:MNK|ENDOCYTE:NVS|AVEXIS:NVS|NOVARTIS GENE:NVS|AKORN:AKRN|LANNETT:LCI|COLLEGIUM:COLL|HARMONY:HRMY|SUPERNUS:SUPN|ASSERTIO:ASRT|AMPHASTAR:AMPH|PACIRA:PCRX|CORCEPT:CORT|EAGLE:EGRX|ACADIA:ACAD|HALOZYME:HALO|UNITED THERAPEUTICS:UTHR|SAREPTA:SRPT|BIOMARIN:BMRN|NEUROCRINE:NBIX|EXELIXIS:EXEL|IONIS:IONS|ALNYLAM:ALNY|MODERNA:MRNA|BIONTECH:BNTX|NOVAVAX:NVAX|DAIICHI:DSNKY|BOEHRINGER INGELHEIM:BIIB'''
al={}
for kv in AL.split('|'):
    k,t=kv.rsplit(':',1);al[norm(k)]=t
al.pop(norm('BOEHRINGER INGELHEIM'),None)
act=set(iss.ticker);cikm=iss.drop_duplicates('ticker').set_index('ticker')
ak=sorted(al,key=len,reverse=True)
have={(o[0],o[1],o[3]) for o in out}
for r in names.itertuples(index=False):
    n=r.name_norm
    for k in ak:
        if (n==k or n.startswith(k+' ')) and al[k] in act:
            t=al[k]
            if (r.source,r.source_name,t) not in have:
                out.append((r.source,r.source_name,n,t,cikm.loc[t,'cik'],cikm.loc[t,'name'],'alias','high',1));have.add((r.source,r.source_name,t))
            break
d=pd.DataFrame(out,columns=['source','source_name','name_norm','ticker','cik','issuer_name','match_type','confidence','n_candidates'])
d['matched_on']=pd.Timestamp.today().normalize()
d=d.sort_values(['source','source_name','ticker']).reset_index(drop=True)
p=R+'sponsor_ticker_map.parquet';d.to_parquet(p+'.part',index=False);os.replace(p+'.part',p)
print(len(d),d.groupby(['source','match_type']).source_name.nunique().to_dict(),'of',names.groupby('source').source_name.nunique().to_dict())
