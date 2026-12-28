# Point-in-time change log over an apis-seat snapshot parquet that is rewritten in place (weekly CronJobs).
# Every distinct row version gets first_seen_at (UTC, when this builder first saw it); a row whose content changes
# (e.g. a well's status) appears again as a new version. available_at = first_seen_at (basis 'observed'), except rows
# present on the FIRST run, whose real publication time is unknown: those get event date + LAG capped at first_seen_at
# (basis 'inferred_lag'), or first_seen_at when the row has no date. Usage: apis_snapshot_pit.py warn|oilgas|pdufa|fdadates
import sys, os, io, json, time, hashlib, urllib.request, pandas as pd, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
SRC = {
    'warn':   ('/mnt/nas/data/code/apis/warn/data/warn.parquet', 'warn_notices_pit_v1.parquet',
               ['notice_date', 'effective_date'], pd.Timedelta(days=7)),
    'oilgas': ('/mnt/nas/data/code/apis/oilgas/data/wells.parquet', 'oilgas_wells_pit_v1.parquet',
               ['spud_date', 'completion_date', 'plugged_date', 'status_date'], pd.Timedelta(days=90)),
    # not an apis source: Hugging Face CSV overwritten daily (found by dataset_sweep 2026-11-04); filedAt = SEC filing date
    'pdufa':  ('https://huggingface.co/datasets/Nidhibhai/pdufa-fda-catalyst-calendar/resolve/main/data/pdufa-upcoming.csv',
               'pdufa_calendar_pit_v1.parquet', ['filedAt'], pd.Timedelta(days=1)),
    # Zenodo record, a new version per edition (dataset_sweep 2026-12-28; pdufa's source stopped 11-11). No date column: the list is a
    # hand-corrected snapshot, so what it says was first knowable here when we first saw it, never at announced_on
    'fdadates': ('https://zenodo.org/api/records/25679099/versions/latest', 'fda_decision_dates_pit_v1.parquet', [], None),
}
def fetch(src):
    if src.startswith('https://zenodo.org/api/'):
        def get(u):
            for wait in (15, 45, None):   # Zenodo answers 504 or nothing for minutes at a time
                try:
                    return urllib.request.urlopen(urllib.request.Request(u, headers={'User-Agent': 'dataset-reader/1'}), timeout=45).read()
                except OSError:
                    if wait is None: raise
                    time.sleep(wait)
        rec = json.loads(get(src))
        return pd.read_csv(io.BytesIO(get(next(f['links']['self'] for f in rec['files'] if f['key'].endswith('.csv')))), dtype=str)
    return pd.read_csv(src) if src.endswith('.csv') else pd.read_parquet(src)
def main():
    src, out, dcols, lag = SRC[sys.argv[1]]
    s = fetch(src)
    now = pd.Timestamp.now(tz='UTC').floor('s')
    s['row_hash'] = [hashlib.sha1(x.encode()).hexdigest()[:16] for x in s.astype(str).agg('\x1f'.join, axis=1)]
    s = s.drop_duplicates('row_hash')
    O = R + out
    # The old log stays in Arrow (pandas object strings of ~10M rows OOM-killed the 11Gi pod 11-27); only new rows go to pandas.
    old = pq.read_table(O) if os.path.exists(O) else None
    sh = pa.array(s.row_hash.values)
    new = s if old is None else s[~pc.is_in(sh, value_set=old['row_hash']).to_numpy(zero_copy_only=False)]
    if old is not None and len(new) > 0.5 * len(s) and os.environ.get('PIT_ALLOW_MASS_CHANGE') != '1':   # a column reorder/retype re-hashes every row
        sys.exit(f'{sys.argv[1]}: {len(new)} of {len(s)} rows look new: schema/format drift, refusing (PIT_ALLOW_MASS_CHANGE=1 to accept)')
    new = new.copy(); new['first_seen_at'] = now
    if old is None and dcols:
        ev = pd.concat([pd.to_datetime(new[c], errors='coerce') for c in dcols], axis=1)
        ev = ev.where(ev <= now.tz_localize(None)).max(axis=1)        # drop future-dated parse errors
        inf = (ev + lag).dt.tz_localize('America/New_York', nonexistent='shift_forward', ambiguous='NaT').dt.tz_convert('UTC')
        new['available_at'] = inf.where(inf < now, now).fillna(now)
        new['available_at_basis'] = (ev.notna() & (inf < now)).map({True: 'inferred_lag', False: 'observed'})
    else:
        new['available_at'] = now; new['available_at_basis'] = 'observed'
    for c in dcols: new[c] = pd.to_datetime(new[c], errors='coerce')
    new['in_latest_snapshot'] = True
    if old is None:
        d = pa.Table.from_pandas(new, preserve_index=False)
    else:
        old = old.set_column(old.schema.get_field_index('in_latest_snapshot'), 'in_latest_snapshot', pc.is_in(old['row_hash'], value_set=sh))
        extra = [c for c in new.columns if c not in old.schema.names]
        for c in extra: old = old.append_column(c, pa.nulls(len(old), pa.Table.from_pandas(new[[c]], preserve_index=False).schema.field(c).type))
        nt = pa.Table.from_pandas(new[old.schema.names], preserve_index=False).cast(old.schema)
        d = pa.concat_tables([old, nt])
    pq.write_table(d, O + '.tmp'); os.replace(O + '.tmp', O)
    print(sys.argv[1], 'rows', d.num_rows, 'new', len(new), 'in_latest', pc.sum(d['in_latest_snapshot']).as_py(), pc.value_counts(d['available_at_basis']).to_pylist())
if __name__ == '__main__':
    main()
