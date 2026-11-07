"""Private-jet trips via apis private-jet-trips (ADS-B recorder, history from 2026-10-19 21:40 ET, 10-min poll) -> 
 refdata/private_jet_trips_vintages.parquet : append-only trip vintages (hash h, captured_at, backfill). A trip is keyed (hex, departure_time); a later poll that completes it (arrival, duration) appends a new vintage.
 refdata/private_jet_owner_ticker.parquet : FAA owner name -> ticker, with match_method (exact_norm = normalized FAA owner string equals a normalized ticker_reference_us company name; everything else UNMAPPED).
Pulls by ICAO business-jet type list, days=3 (daily) or 90 (backfill). available_at INFERRED: arrival_time if the trip is complete, else last_seen (the recorder polls every 10 min; a trip is knowable only once seen).
Airport end is null when the aircraft was first/last seen at cruise (source behaviour). Usage: private_jet_trips.py backfill | daily"""
import sys,re,pandas as pd,_apis_util as u
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
TYPES=['GLF6','GLF5','GLF4','GLF3','GLEX','GL5T','GL6T','GL7T','GL8T','FA7X','FA8X','FA6X','FA50','FA900','F900','F2TH','C56X','C680','C68A','C700','C750','C560','C550','C525','C25A','C25B','C25C','CL60','CL30','CL35','E55P','E50P','E545','E550','LJ45','LJ60','LJ75','LJ35','H25B','HDJT','PRM1','B350','PC24','SF50','CL64','BE40','G280','G650','G550','GALX']
back=len(sys.argv)>1 and sys.argv[1]=='backfill'
rows=[];bad=0
for i in range(0,len(TYPES),10):
    t=TYPES[i:i+10]
    r=u.call('private-jet-trips',{'aircraftTypes':t,'days':90 if back else 3,'includeInProgress':True,'ownerDetails':True,'maxItems':500})
    if r is None:bad+=1;print('FAIL',t);continue
    if r['truncated']:
        for x in t:   # split truncated groups per type
            q=u.call('private-jet-trips',{'aircraftTypes':[x],'days':90 if back else 3,'includeInProgress':True,'ownerDetails':True,'maxItems':500})
            if q is None:bad+=1;print('FAIL',x);continue
            if q['truncated']:   # one type can't split further: lift the cap
                q=u.call('private-jet-trips',{'aircraftTypes':[x],'days':90 if back else 3,'includeInProgress':True,'ownerDetails':True,'maxItems':20000}) or q
                if q['truncated']:bad+=1;print('TRUNC',x)
            rows+=q['items']
    else:rows+=r['items']
    print(t[0],len(rows),flush=True)
if rows:
    d=pd.DataFrame(rows).drop(columns=['source','callsign'],errors='ignore').rename(columns={'icaoType':'icao_type','departureTime':'departure_time','departureAirport':'dep_airport','departureAirportName':'dep_airport_name','departureCity':'dep_city','departureCountry':'dep_country','arrivalTime':'arrival_time','arrivalAirport':'arr_airport','arrivalAirportName':'arr_airport_name','arrivalCity':'arr_city','arrivalCountry':'arr_country','durationMin':'duration_min','inProgress':'in_progress','lastSeen':'last_seen','lastLatitude':'last_lat','lastLongitude':'last_lon','lastAltitudeFt':'last_alt_ft','ownerName':'owner_name','ownerType':'owner_type','ownerCity':'owner_city','ownerState':'owner_state','yearBuilt':'year_built','nNumber':'n_number'})
    for c in('departure_time','arrival_time','last_seen'):d[c]=pd.to_datetime(d[c],utc=True)
    d['available_at']=d.arrival_time.fillna(d.last_seen)
    d=d.drop_duplicates(['hex','departure_time','arrival_time','last_seen'])
    h=d.drop(columns=['last_lat','last_lon','last_alt_ft','positions','last_seen','duration_min'],errors='ignore')
    print('trips',len(d),'bad',bad,'merged',u.merge(R+'private_jet_trips_vintages.parquet',d,back))
    # owner -> ticker map
    ref=pd.read_parquet(R+'ticker_reference_us.parquet',columns=['ticker','name','type','active'])
    ref=ref[ref.type.isin(['CS','ADRC','PFD','ETF','ETS'])|ref.type.isna()]
    SUF=r'\b(INCORPORATED|INC|CORPORATION|CORP|COMPANY|CO|LLC|LP|LTD|LIMITED|PLC|HOLDINGS|HOLDING|GROUP|THE|NA|N A|TRUSTEE)\b'
    def norm(s):return re.sub(r'\s+',' ',re.sub(SUF,' ',re.sub(r'[^A-Z0-9 ]',' ',str(s).upper()))).strip()
    ref['k']=ref.name.map(norm);ref=ref[ref.k.str.len()>=4]
    m=ref.sort_values('active',ascending=False).drop_duplicates('k').set_index('k')
    o=d[['owner_name','owner_type','owner_state']].dropna(subset=['owner_name']).drop_duplicates('owner_name').copy()
    o['k']=o.owner_name.map(norm)
    o['ticker']=o.k.map(m.ticker);o['matched_name']=o.k.map(m.name)
    o['match_method']=o.ticker.map(lambda v:'exact_norm' if isinstance(v,str) else 'unmapped')
    o=o.drop(columns='k');o['captured_at']=pd.Timestamp.now(tz='UTC')
    p=R+'private_jet_owner_ticker.parquet'
    try:o=pd.concat([pd.read_parquet(p),o]).sort_values('captured_at').drop_duplicates('owner_name',keep='last')
    except FileNotFoundError:pass
    o.to_parquet(p+'.part',index=False);import os;os.replace(p+'.part',p)
    print('owners',len(o),'mapped',int((o.match_method!='unmapped').sum()))
