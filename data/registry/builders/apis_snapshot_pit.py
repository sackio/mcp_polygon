# Point-in-time change log over an apis-seat snapshot parquet that is rewritten in place (weekly CronJobs).
# Every distinct row version gets first_seen_at (UTC, when this builder first saw it); a row whose content changes
# (e.g. a well's status) appears again as a new version. available_at = first_seen_at (basis 'observed'), except rows
# present on the FIRST run, whose real publication time is unknown: those get event date + LAG capped at first_seen_at
# (basis 'inferred_lag'), or first_seen_at when the row has no date. Usage: apis_snapshot_pit.py warn|oilgas|pdufa
import sys, os, hashlib, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
SRC = {
    'warn':   ('/mnt/nas/data/code/apis/warn/data/warn.parquet', 'warn_notices_pit_v1.parquet',
               ['notice_date', 'effective_date'], pd.Timedelta(days=7)),
    'oilgas': ('/mnt/nas/data/code/apis/oilgas/data/wells.parquet', 'oilgas_wells_pit_v1.parquet',
               ['spud_date', 'completion_date', 'plugged_date', 'status_date'], pd.Timedelta(days=90)),
    # not an apis source: Hugging Face CSV overwritten daily (found by dataset_sweep 2026-11-04); filedAt = SEC filing date
    'pdufa':  ('https://huggingface.co/datasets/Nidhibhai/pdufa-fda-catalyst-calendar/resolve/main/data/pdufa-upcoming.csv',
               'pdufa_calendar_pit_v1.parquet', ['filedAt'], pd.Timedelta(days=1)),
}
def main():
    src, out, dcols, lag = SRC[sys.argv[1]]
    s = pd.read_csv(src) if src.endswith('.csv') else pd.read_parquet(src)
    now = pd.Timestamp.now(tz='UTC').floor('s')
    s['row_hash'] = [hashlib.sha1(x.encode()).hexdigest()[:16] for x in s.astype(str).agg('\x1f'.join, axis=1)]
    s = s.drop_duplicates('row_hash')
    O = R + out
    old = pd.read_parquet(O) if os.path.exists(O) else None
    new = s if old is None else s[~s.row_hash.isin(set(old.row_hash))]
    new = new.copy(); new['first_seen_at'] = now
    if old is None:
        ev = pd.concat([pd.to_datetime(new[c], errors='coerce') for c in dcols], axis=1)
        ev = ev.where(ev <= now.tz_localize(None)).max(axis=1)        # drop future-dated parse errors
        inf = (ev + lag).dt.tz_localize('America/New_York', nonexistent='shift_forward', ambiguous='NaT').dt.tz_convert('UTC')
        new['available_at'] = inf.where(inf < now, now).fillna(now)
        new['available_at_basis'] = (ev.notna() & (inf < now)).map({True: 'inferred_lag', False: 'observed'})
    else:
        new['available_at'] = now; new['available_at_basis'] = 'observed'
    for c in dcols: new[c] = pd.to_datetime(new[c], errors='coerce')
    d = new if old is None else pd.concat([old, new], ignore_index=True)
    d['in_latest_snapshot'] = d.row_hash.isin(set(s.row_hash))
    d.to_parquet(O + '.tmp', index=False); os.replace(O + '.tmp', O)
    print(sys.argv[1], 'rows', len(d), 'new', len(new), 'in_latest', int(d.in_latest_snapshot.sum()), d.available_at_basis.value_counts().to_dict())
if __name__ == '__main__':
    main()
