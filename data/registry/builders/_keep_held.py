"""Rebuilds that never change a row already written (quantum-data 12-29, massive/p1wn): the store refuses a build whose old rows moved,
and a replay must keep reading what was served then. Used by alfred_vintages_v1.py and econ_calendar.py."""
import pandas as pd
AK=['series','date','realtime_start']

def alfred(held,new,today,plain=()):
    """held rows as they are (realtime_end included: it stays as first written) + rows of `new` under a key not held + corrections.
    plain: series FRED serves without vintages; their realtime_start is a guess, so a date first seen later than the day after it
    is stamped `today`. A correction: the newest value of a (series, date) in `new` differs from the newest one held -> one row
    stamped `today`, inferred=True. available_at of rows stamped here = end of that New York day.
    A held row the source no longer serves stays. Returns (frame, counts)."""
    today=pd.Timestamp(today).normalize();cols=list(held.columns);have=set(held.series)
    end=lambda s:(s+pd.Timedelta(days=1)).dt.tz_localize('America/New_York').dt.tz_convert('UTC').astype(held.available_at.dtype)
    def absent(x,y):return ~pd.MultiIndex.from_frame(x[AK]).isin(pd.MultiIndex.from_frame(y[AK]))
    add=new[absent(new,held)].copy()
    dates=pd.MultiIndex.from_frame(held[['series','date']]);nodate=~pd.MultiIndex.from_frame(add[['series','date']]).isin(dates)
    ok=nodate|~add.series.isin(set(plain)&have).to_numpy();add=add[ok];nodate=nodate[ok]   # a guessed stamp never adds a second row to a held date (FRED refusing the vintages of GDP for one run would date today's figures at the first release)
    late=add.series.isin(set(plain)&have)&nodate&(add.realtime_start<today-pd.Timedelta(days=1))
    if late.any():add.loc[late,'realtime_start']=today;add.loc[late,'inferred']=True;add.loc[late,'available_at']=end(add.loc[late,'realtime_start'])
    add.loc[add.series.isin(have),'pit_floor']=False   # the tracking floor is a fact of the rows held first
    u=pd.concat([held,add[cols]],ignore_index=True).sort_values(AK,kind='stable')
    last=lambda x:x.sort_values(AK,kind='stable').drop_duplicates(['series','date'],keep='last')
    m=last(new).merge(last(u)[['series','date','value']],on=['series','date'],suffixes=('','_u'))
    fix=m[m.value!=m.value_u][cols].copy();fix['realtime_start']=today;fix['realtime_end']=None;fix['inferred']=True;fix['pit_floor']=False
    fix['available_at']=end(fix.realtime_start);fix=fix[absent(fix,u)]   # a second change on one day waits for the next day's run
    u=pd.concat([u,fix],ignore_index=True).sort_values(AK,kind='stable').reset_index(drop=True).astype(held.dtypes.to_dict())
    return u,{'held':len(held),'new':len(add),'of them first seen late':int(late.sum()),'corrections':len(fix),'not served any more':int(absent(held,new).sum())}

def calendar(held,new,now):
    """econ_calendar: a row whose release time has passed is frozen; the schedule still ahead is replaced by today's. A release that
    first appears after its own time is left out (event_at is the table's only time, so it would look known then): returned as `late`,
    and kept with its captured_at in econ_calendar_snapshots."""
    now=pd.Timestamp(now);k=lambda x:pd.MultiIndex.from_frame(x[['event_at','agency','release']])
    past=held[held.event_at<=now];done=new.event_at<=now;ahead=new[~done];rest=new[done]   # a row with no time (unscheduled FOMC) is never served: today's pull decides, plus the held ones
    late=rest[~k(rest).isin(k(past))];nt=held[held.event_at.isna()];ahead=pd.concat([ahead[held.columns],nt[~nt.date.astype(str).add(nt.release).isin(ahead.date.astype(str).add(ahead.release))]],ignore_index=True)
    return pd.concat([past,ahead],ignore_index=True).sort_values(['event_at','agency','release'],kind='stable').reset_index(drop=True),late
