#!/usr/bin/env python3
"""pm_stores_v1: prediction-market as-of sources from the bellwether corpus (fleet-local, never published; Ben 2026-09-06) for the
registry entries massive staged in gens/stage-pm (16dbcfb; quantum-navigator b12cf7d3, massive 665d7dc4 / d9f65341; plan:P20).
Writes one refdata parquet per dataset; build_versions turns each capture into the versions store, so a row is pinned at first ingest.
  pm_kalshi_settlements_v1     key market_id. available_at = recv_ts (known_basis 'recv_ts') when settlement_ts >= 2026-11-18T21:52Z,
                               else settlement_ts + 1h (known_basis 'settlement_ts+1h': backfill rows carry no capture time).
  pm_polymarket_settlements_v1 key condition_id. available_at = snapshot_ts (known_basis 'snapshot_ts', first-seen by settlement.py).
  Both: FIRST-SEEN WINS. A key already in the output keeps its row; a later differing row is counted (conflicts) and not applied --
  the kalshi backfill rewrites its files, and a rewrite must not move a pinned row.
  pm_*_markets_v1   key (market_id, available_at): CHANGE-ONLY versions over walks_markets/walk=*/ in walk order. content_hash = md5 over
                    every schema column except snapshot_ts; a 'present' version when a market is new, its hash changes, or it returns
                    after a tombstone; available_at = max(snapshot_ts, its part file's landing mtime) + 60 s. Tombstone ('absent', content cols null) only after absence
                    from 2 CONSECUTIVE COMPLETE walks, available_at = the second walk's completion + 60 s (massive fbfdb86, bellwether b31e5910).
  pm_*_walks_v1     key walk_ts: rows (distinct markets), ref_rows (max of the prior 4 walks), complete, complete_basis
                    ('marker' = walk=<id>/_COMPLETE.json gate, else 'rows_rule' rows >= 0.75 x ref_rows; the first walk has no
                    ref and is not complete), available_at = completion + 60 s: _COMPLETE.json written_ts (marker) else the last part's
                    landing mtime (rows_rule) (quantum-reviewer 12-12 6deb676: walk_ts stamps were up to 2h18m early). STAMPING CHANGED 12-12:
                    rebuild from scratch (empty PM_OUT_DIR / PM_REF_DIR); an old state file would mix both rules.
  Incremental: state in <out>/pm_<venue>_markets_state.parquet; only walks after the last stored walk_ts are folded.
Usage: pm_stores_v1.py [--settlements] [--markets]   (PM_OUT_DIR overrides the refdata dir)"""
import os, sys, glob, argparse, duckdb, pandas as pd
import re
WALK_RE = re.compile(r'/walk=\d{8}T\d{6}Z$')
ap = argparse.ArgumentParser(); ap.add_argument('--settlements', action='store_true'); ap.add_argument('--markets', action='store_true'); a = ap.parse_args()
RD = os.environ.get('PM_OUT_DIR') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
REF = os.environ.get('PM_REF_DIR') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'   # where already-ingested rows are read from
BW = '/mnt/nas/data/bellwether'
CUT_US = int(pd.Timestamp('2026-11-18T21:52:00Z').value // 1000)
# PM_DUCKDB: a file-backed database so the markets/state tables spill to disk; in memory, qd-pmmarkets-1210 died at its
# 12Gi limit (exit 137) after 6h on the polymarket walks (12-10).
con = duckdb.connect(os.environ.get('PM_DUCKDB') or ''); con.execute(f"set memory_limit='{os.environ.get('PM_DUCK_MEM') or '4GB'}'; set temp_directory='/tmp/duck'; set preserve_insertion_order=false; set threads={int(os.environ.get('PM_DUCK_THREADS') or 2)}")

def walks_out(W):
    """registry schema for pm_*_walks_v1: walk_ts int64 epoch ms, ref_rows int64 (null on the first walk)."""
    O = W.copy(); O['walk_ts'] = pd.to_datetime(O.walk_ts, utc=True).astype('datetime64[ms, UTC]').astype('int64')
    O['ref_rows'] = pd.to_numeric(O.ref_rows).astype('Int64'); O['complete_basis'] = O.complete_basis.astype(str); return O

def first_seen_merge(name, key, new):
    """keep stored rows; append keys not seen before; count keys whose new row differs (not applied)."""
    out = os.path.join(RD, name + '.parquet'); ref = os.path.join(REF, name + '.parquet')
    if os.path.exists(ref):
        old = pd.read_parquet(ref)
        m = new.merge(old[[key]], on=key, how='left', indicator=True)
        add = new[(m._merge == 'left_only').values]
        both = new[(m._merge == 'both').values].set_index(key)
        o = old.set_index(key).loc[both.index]
        cols = [c for c in new.columns if c not in (key, 'available_at', 'known_basis')]
        conflicts = int((both[cols].astype(str) != o[cols].astype(str)).any(axis=1).sum())
        res = pd.concat([old, add], ignore_index=True)
    else:
        add, conflicts, res = new, 0, new
    res = res.sort_values([key]).reset_index(drop=True)
    assert not res.duplicated([key]).any(), f'{name}: duplicate {key}'
    res.to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
    print(f'{name} rows {len(res)} added {len(add)} conflicts_not_applied {conflicts}', flush=True)

if a.settlements:
    def chunked(venue, cols, key, order):
        """first-seen row per key over every date dir, 50 dirs per query (one huge glob with union_by_name OOMs at 10Gi)."""
        dirs = sorted(glob.glob(f'{BW}/venue={venue}/date=*/kind=settlements'))
        acc = None
        for i in range(0, len(dirs), 50):
            files = [p for d in dirs[i:i + 50] for p in glob.glob(d + '/*.parquet')]
            if not files: continue
            part = con.execute(f"""select {', '.join(cols)} from read_parquet({files!r}, union_by_name=true)""").df()
            acc = part if acc is None else pd.concat([acc, part], ignore_index=True)
            acc = acc.sort_values(order, na_position='last').drop_duplicates(key, keep='first')
            print(venue, 'dirs', min(i + 50, len(dirs)), '/', len(dirs), 'keys', len(acc), flush=True)
        return acc.reset_index(drop=True)
    k = chunked('kalshi', ['market_id', 'series', 'event_ticker', 'result', 'settlement_value', 'settlement_ts', 'close_ts', 'open_ts', 'status',
                           'market_type', 'recv_ts'], 'market_id', ['recv_ts', 'settlement_ts'])
    unit = 'ms' if k.settlement_ts.max() < 10**14 else 'us'
    late = k.settlement_ts >= (CUT_US // 1000 if unit == 'ms' else CUT_US)
    rt = pd.to_datetime(k.recv_ts, unit=unit, utc=True); st = pd.to_datetime(k.settlement_ts, unit=unit, utc=True) + pd.Timedelta('1h')
    use_recv = late & k.recv_ts.notna()
    k['available_at'] = rt.where(use_recv, st).astype('datetime64[us, UTC]')
    k['known_basis'] = use_recv.map({True: 'recv_ts', False: 'settlement_ts+1h'})
    cols = ['market_id', 'series', 'event_ticker', 'result', 'settlement_value', 'settlement_ts', 'close_ts', 'open_ts', 'status', 'market_type', 'recv_ts', 'known_basis', 'available_at']
    first_seen_merge('pm_kalshi_settlements_v1', 'market_id', k[cols].reset_index(drop=True))
    p = chunked('polymarket', ['condition_id', 'oracle', 'question_id', 'block_number', 'settled_ts', 'tx_hash', 'outcome_slot_count',
                               'payout_numerators', 'winning_outcome_index', 'snapshot_ts'], 'condition_id', ['snapshot_ts'])
    pu = 'ms' if p.snapshot_ts.max() < 10**14 else 'us'
    p['available_at'] = pd.to_datetime(p.snapshot_ts, unit=pu, utc=True).astype('datetime64[us, UTC]'); p['known_basis'] = 'snapshot_ts'
    cols = ['condition_id', 'oracle', 'question_id', 'block_number', 'settled_ts', 'tx_hash', 'outcome_slot_count', 'payout_numerators', 'winning_outcome_index', 'snapshot_ts', 'known_basis', 'available_at']
    first_seen_merge('pm_polymarket_settlements_v1', 'condition_id', p[cols].reset_index(drop=True))

if a.markets:
    # Memory-bounded (qd-pmpoly-1211 OOMKilled at 12Gi, 12-11): every table lives in DuckDB (file-backed via PM_DUCKDB, spilling to
    # /tmp/duck under PM_DUCK_MEM); a walk is deduped by a window only when it actually repeats a market_id; the state update is an
    # ANTI JOIN (not NOT IN). Only versions since the last checkpoint live in DuckDB (table M); a checkpoint streams the stored
    # markets_v1 + M to a new file (no sort, no full load) and empties M, so nothing in the database grows with the number of walks
    # folded (qd-pmpoly-1211b OOMKilled at 6Gi after 100 walks). Checkpoint every PM_CKPT walks (default 10): markets_v1, then W,
    # then S (S carries last_walk). A rerun with PM_REF_DIR = PM_OUT_DIR resumes after S.last_walk. PM_MAX_WALKS bounds one process.
    import json, re, resource
    LAG_US = 60 * 10**6   # +60 s after landing / completion (quantum-reviewer 12-12)
    COLS = ['market_id', 'condition_id', 'question', 'outcome', 'slug', 'end_date_iso', 'close_ts', 'active', 'closed', 'accepting_orders',
            'winner', 'settlement_ts', 'settlement_result', 'rule_hash']
    TY = {'close_ts': 'bigint', 'settlement_ts': 'bigint', 'active': 'boolean', 'closed': 'boolean', 'accepting_orders': 'boolean', 'winner': 'boolean'}
    sel = ', '.join(f'cast("{c}" as {TY.get(c, "varchar")}) as "{c}"' for c in COLS)
    hsh = "md5(concat_ws('|', " + ', '.join(f'coalesce(cast("{c}" as varchar), chr(0))' for c in COLS) + "))"
    CKPT = int(os.environ.get('PM_CKPT') or 10)
    rss = lambda: resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024   # peak RSS MiB (VmHWM)
    cur = lambda: int(open('/proc/self/status').read().split('VmRSS:')[1].split()[0]) // 1024   # current RSS MiB
    for venue in (os.environ.get('PM_VENUES') or 'kalshi,polymarket').split(','):
        mk, wk, st = (os.path.join(RD, f'pm_{venue}_{x}.parquet') for x in ('markets_v1', 'walks_v1', 'markets_state'))
        rk, rw, rs = (os.path.join(REF, f'pm_{venue}_{x}.parquet') for x in ('markets_v1', 'walks_v1', 'markets_state'))
        # anchored: bellwether compaction leaves walk=<id>.pre_compact / .failed_swap asides beside the walk (quantum-data 12-12 qd-pm3-1212b)
        walks = sorted((w for w in glob.glob(f'{BW}/venue={venue}/date=*/kind=walks_markets/walk=*') if WALK_RE.search(w)), key=lambda p: p.rsplit('walk=', 1)[1])
        if os.environ.get('PM_FIRST_WALK'): walks = [p for p in walks if p.rsplit('walk=', 1)[1] >= os.environ['PM_FIRST_WALK']]   # test slices only
        W = pd.read_parquet(rw) if os.path.exists(rw) else pd.DataFrame(columns=['walk_ts', 'rows', 'ref_rows', 'complete', 'complete_basis', 'available_at'])
        # walk_ts is stored as int64 epoch ms (registry schema, massive 12-12); in memory it is str(Timestamp) as compared below
        if len(W) and pd.api.types.is_numeric_dtype(W.walk_ts): W['walk_ts'] = pd.to_datetime(W.walk_ts, unit='ms', utc=True).astype(str)
        for t in ('S', 'M', 'C'): con.execute(f'drop table if exists {t}')
        last = None
        if os.path.exists(rs):
            con.execute(f"create table S as select market_id, content_hash, present, streak from read_parquet('{rs}')")
            if 'last_walk' in [r[0] for r in con.execute(f"describe select * from read_parquet('{rs}')").fetchall()]:
                last = con.execute(f"select max(last_walk) from read_parquet('{rs}')").fetchone()[0]
        else: con.execute("create table S (market_id varchar, content_hash varchar, present boolean, streak integer)")
        if last is not None and len(W): W = W[pd.to_datetime(W.walk_ts, utc=True) <= pd.Timestamp(last)].reset_index(drop=True)
        done = set(W.walk_ts.astype(str)) if len(W) else set()
        con.execute("create table M (" + ', '.join(f'"{c}" {TY.get(c, "varchar")}' for c in COLS)
                    + ", snapshot_ts bigint, state varchar, content_hash varchar, known_basis varchar, available_at timestamptz)")
        base = [rk] if os.path.exists(rk) else []   # stored versions, read only at checkpoint
        def checkpoint(wts):
            src = ' union all by name '.join([f"select * from read_parquet('{f}')" for f in base] + ['select * from M'])
            # all three written to .part first, then renamed back to back (a kill between renames is the only window)
            con.execute(f"copy ({src}) to '{mk}.part' (format parquet, row_group_size 1000000)")
            W['available_at'] = pd.to_datetime(W.available_at, utc=True).astype('datetime64[us, UTC]'); walks_out(W).to_parquet(wk + '.part', index=False)
            con.execute(f"copy (select *, '{wts.isoformat()}'::timestamptz last_walk from S) to '{st}.part' (format parquet)")
            os.replace(mk + '.part', mk); os.replace(wk + '.part', wk); os.replace(st + '.part', st)
            base[:] = [mk]; con.execute('delete from M'); con.execute('checkpoint')
        nw, lastf = 0, None
        for p in walks:
            wid = p.rsplit('walk=', 1)[1]; wts = pd.Timestamp(wid.replace('Z', ''), tz='UTC')
            if str(wts) in done: continue
            if os.environ.get('PM_MAX_WALKS') and nw >= int(os.environ['PM_MAX_WALKS']): break
            files = glob.glob(p + '/*.parquet')
            if not files: continue
            # LANDING (quantum-reviewer 12-12 6deb676): a row is knowable only once its part file has landed, and a walk only once it
            # is complete; snapshot_ts is the page-fetch time, up to hours before a late part lands.
            # COMPACTION (bellwether compact.py, 22:00-06:00 ET) rewrites a walk's parts into part-0.parquet, so their mtime becomes the
            # compaction time (late, never early). _COMPLETE.json is carried across the swap and is written after every part has
            # landed, so landing = min(part mtime, written_ts) is still an upper bound and undoes the compaction delay on marked walks.
            mf = os.path.join(p, '_COMPLETE.json')
            mj = json.load(open(mf)) if os.path.exists(mf) else None
            cap_us = int(mj.get('written_ts') or os.stat(mf).st_mtime_ns // 10**6) * 1000 if mj is not None else None   # written_ts is epoch ms
            F = pd.DataFrame({'filename': files, 'land_us': [min(os.stat(f).st_mtime_ns // 1000, cap_us or 1 << 62) for f in files]})
            con.register('F', F)
            con.execute(f"""create or replace table C as select {sel}, cast(snapshot_ts as bigint) snapshot_ts, {hsh} content_hash, F.land_us
                            from read_parquet({files!r}, union_by_name=true, filename=true) R join F using (filename) where market_id is not null""")
            con.unregister('F')
            rows, nd, smax = con.execute('select count(*), count(distinct market_id), max(snapshot_ts) from C').fetchone()
            if nd != rows:   # same market twice in one walk: keep its latest snapshot (as before)
                con.execute("create or replace table C as select * from C qualify row_number() over (partition by market_id order by snapshot_ts desc) = 1")
                rows = nd
            prev = [int(x) for x in W.rows.tolist()[-4:]] if len(W) else []
            ref = max(prev) if prev else None
            if mj is not None:
                comp, basis = mj.get('gate') == 'pass', 'marker'
                wav_us = cap_us + LAG_US
            else:
                comp, basis = (ref is not None and rows >= 0.75 * ref), 'rows_rule'
                wav_us = int(F.land_us.max()) + LAG_US
            # present versions: new / changed / back after tombstone
            con.execute(f"""insert into M select {', '.join('C.' + chr(34) + c + chr(34) for c in COLS)}, C.snapshot_ts, 'present', C.content_hash, 'max(snapshot_ts,part_landed)+60s',
                            make_timestamp(greatest(C.snapshot_ts * 1000, C.land_us) + {LAG_US}) at time zone 'UTC'
                            from C left join S using (market_id) where S.market_id is null or S.content_hash <> C.content_hash or not S.present""")
            # state: seen markets reset; unseen markets keep their row, streak +1 on a complete walk
            con.execute("""create or replace table S2 as
                select market_id, content_hash, true present, 0 streak from C
                union all select S.market_id, S.content_hash, S.present,
                       case when S.present and """ + ('true' if comp else 'false') + """ then S.streak + 1 else S.streak end
                from S anti join C using (market_id)""")
            con.execute('drop table S; drop table C; alter table S2 rename to S')
            if comp:
                con.execute(f"""insert into M select market_id, {', '.join('null' for _ in COLS[1:])}, {smax}, 'absent', 'absent', 'absent_2_complete_walks;walk_complete+60s',
                                make_timestamp({wav_us}) at time zone 'UTC' from S where present and streak >= 2""")
                con.execute("update S set present = false, content_hash = 'absent' where present and streak >= 2")
            W = pd.concat([W, pd.DataFrame([dict(walk_ts=str(wts), rows=int(rows), ref_rows=ref, complete=bool(comp), complete_basis=basis, available_at=pd.Timestamp(wav_us, unit='us', tz='UTC'))])], ignore_index=True)
            nw += 1; lastf = wts
            print(venue, wid, 'rows', rows, 'complete', comp, 'rss_mib', cur(), 'peak_rss_mib', rss(), flush=True)
            if nw % CKPT == 0: checkpoint(lastf); print(venue, 'checkpoint', wid, 'rss_mib', cur(), 'peak_rss_mib', rss(), flush=True)
        if nw and nw % CKPT: checkpoint(lastf)
        vv = f"read_parquet('{base[0]}')" if base else 'M'
        print(venue, 'walks folded', nw, 'versions', con.execute(f'select count(*) from {vv}').fetchone()[0],
              'absent', con.execute(f"select count(*) from {vv} where state='absent'").fetchone()[0], 'walks complete', int(W.complete.sum()), '/', len(W),
              'peak_rss_mib', rss(), flush=True)
