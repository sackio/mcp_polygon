#!/usr/bin/env python3
"""Load or drop a list of per-ticker tape files in the replay publisher's cache, one report per run.
TL_VOL=s7n1 (default, live since 12-26 18:37 ET): qf-tape-cache-s7n1; the command runs itself on server7 over ssh. TL_VOL=fast6c: server6's old cache, run here.

  tape_list.py check|load|drop <list.tsv> --tag NAME [--sha HEX] [--go] [--mbps 40] [--floor 1] [--keep other.tsv ...]
  tape_list.py holds

List: tab separated, header optional. Columns kind,ticker,day (or ticker,session[,kind]); kind trades, quotes or both
(default both). load copies NAS files at the given rate, only if all of them fit, checks every size after, then keeps the
list as a hold under HOLDS/<tag>.tsv. drop removes a file only if it is on the NAS at the same size and no other hold,
--keep list or running qe- replay near that day names it; without --go it only counts. With --go the
tag lets go of the listed files, so a file two tags share goes when the second one drops it. Stop a load: touch .cache/STOP_LOAD in this repo
(or /tmp/claude-1000/STOP_LOAD on the host that runs it).
"""
import argparse, collections, csv, datetime as dt, glob, hashlib, json, os, re, shlex, shutil, subprocess as sp, sys, threading, time, uuid
from concurrent.futures import ThreadPoolExecutor as Pool

NAS = os.environ.get('TL_NAS', '/mnt/nas/data/quantum/zticker/us_stocks_sip/')
VOL = os.environ.get('TL_VOL', 's7n1')
CACHE = os.environ.get('TL_CACHE', {'fast6c': '/mnt/server6_nvme_c/tape-cache/', 's7n1': '/mnt/s7disk/n1/tape-cache/'}[VOL])
HOLDS = os.environ.get('TL_HOLDS', '/mnt/nas/data/code/forks/mcp_polygon/.cache/tape_lists/')
KUBE = '/mnt/nas/data/code/server_admin/k8s-credentials/clusters/barn-cluster.yaml'
STOP = '/tmp/claude-1000/STOP_LOAD'
STOP_NAS = '/mnt/nas/data/code/forks/mcp_polygon/.cache/STOP_LOAD'      # seen from every host
KINDS = ('trades', 'quotes')


def say(*a):
    print(time.strftime('%T'), *a, flush=True)


def rows(path):
    """{(kind, ticker, day)} named by a list."""
    raw = [r for r in csv.reader(open(path), delimiter='\t') if r]
    head = [c.lower() for c in raw[0]]
    if 'ticker' in head:
        raw = raw[1:]
        head = ['day' if c == 'session' else c for c in head]
    else:
        head = ['kind', 'ticker', 'day']
    out = set()
    for r in raw:
        x = dict(zip(head, r))
        kind, day = (x.get('kind') or 'both').replace('_v1', ''), x['day'][:10]
        dt.date.fromisoformat(day)
        if kind not in KINDS + ('both',) or not x['ticker']:
            sys.exit(f'{path}: bad row {r}')
        out |= {(k, x['ticker'], day) for k in (KINDS if kind == 'both' else (kind,))}
    return out


def src(f):
    k, t, d = f
    return f'{NAS}{k}_v1/ticker={t}/year_month={d[:7]}/{d}.parquet'


def dst(f):
    k, t, d = f
    return f'{CACHE}{d}/mnt__nas__data__quantum__zticker__us_stocks_sip__{k}_v1__ticker={t}__year_month={d[:7]}__{d}.parquet'


def size(p):
    try:
        return os.path.getsize(p)
    except FileNotFoundError:
        return None


def scan(files):
    """{file: (state, NAS bytes)}: ok, miss (not cached at full size), absent (not on the NAS)."""
    def one(f):
        s = size(src(f))
        return f, ('absent', 0) if s is None else ('ok' if size(dst(f)) == s else 'miss', s)
    with Pool(64) as e:
        return dict(e.map(one, sorted(files, key=lambda f: (f[2], f[1], f[0]))))


def tally(m):
    c = {}
    for st, b in m.values():
        n = c.setdefault(st, [0, 0])
        n[0] += 1
        n[1] += b
    return {k: f'{n} files {b/1e9:.2f} GB' for k, (n, b) in sorted(c.items())} or 'none'


def room():
    """Bytes free before the pool is 93% full or the cache quota has 4.2 GB left (df alone overstates it)."""
    if os.environ.get('TL_ROOM'):
        return float(os.environ['TL_ROOM'])
    q = f'sudo -n zpool list -Hp -o alloc,size {VOL}'
    a, z = map(int, sp.run(q.split() if VOL == 's7n1' else ['ssh', '-p', '4999', 'ben@192.168.1.236', q],
                           capture_output=True, text=True, timeout=60, check=True).stdout.split())
    return min(.93 * z - a, shutil.disk_usage(CACHE).free - 4.2e9)


def running_days():
    if os.environ.get('TL_ROOM'):
        return []
    if 'TL_BUSY' in os.environ:     # sent by the calling host: server7 has no kubectl
        return [dt.date.fromisoformat(x) for x in os.environ['TL_BUSY'].split(',') if x]
    j = json.loads(sp.run(['kubectl', f'--kubeconfig={KUBE}', '-n', 'quantum-feed', 'get', 'pods', '-o', 'json'],
                          capture_output=True, text=True, timeout=60, check=True).stdout)
    names = [p['metadata']['name'] for p in j['items'] if p['status'].get('phase') in ('Running', 'Pending')]
    blind = [n for n in names if n.startswith('qe-') and re.search(r'-20\d\d-\d\d-', n) and not re.search(r'-d\d{6}', n)]
    if blind:       # week-labeled runs carry no date: only the list's maker knows which files they open
        say(f'WARNING: {len(blind)} running replays have no day in their name and are NOT protected here:', ' '.join(blind))
    return [dt.date(2000 + int(m[:2]), int(m[2:4]), int(m[4:]))
            for n in names if n.startswith('qe-') for m in re.findall(r'-d(\d{6})', n)]


def load(files, a):
    m = scan(files)
    todo = [f for f, (st, _) in m.items() if st == 'miss']
    need, have = sum(m[f][1] for f in todo), room()
    say(f'{a.tag}: {len(files)} files,', tally(m), f'| to load {need/1e9:.2f} GB, room {have/1e9:.2f} GB')
    if need > have - a.floor * 1e9:
        sys.exit(f'not enough room ({a.floor} GB stays free), nothing loaded')
    if a.mode == 'check':
        return
    lock, bucket, rate = threading.Lock(), [0.0, time.monotonic()], a.mbps * 1e6

    def one(f):
        s = m[f][1]
        with lock:
            t = time.monotonic()
            bucket[0] = min(rate / 4, bucket[0] + (t - bucket[1]) * rate) - s
            bucket[1] = t
            wait = max(0, -bucket[0] / rate)
        time.sleep(wait)
        p = dst(f)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        tmp = f'{p}.{uuid.uuid4().hex[:8]}.partial'
        try:
            v = open(src(f), 'rb').read()
            if len(v) != s:
                raise OSError('short read')
            with open(tmp, 'wb') as o:
                o.write(v)
            os.replace(tmp, p)
        except OSError as e:
            say('FAILED', f, e)
            if os.path.exists(tmp):
                os.unlink(tmp)

    for i in range(0, len(todo), 200):
        part = todo[i:i + 200]
        if os.path.exists(STOP) or os.path.exists(STOP_NAS):
            sys.exit(f'stopped by STOP_LOAD at {i} of {len(todo)}')
        if room() < sum(m[f][1] for f in part):
            sys.exit(f'room ran out at {i} of {len(todo)}')
        with Pool(8) as e:
            list(e.map(one, part))
    m = scan(files)
    os.makedirs(HOLDS, exist_ok=True)
    with open(f'{HOLDS}{a.tag}.tsv', 'w') as o:
        o.write('kind\tticker\tday\n' + ''.join('\t'.join(f) + '\n' for f in sorted(files)))
    bad = {st: [f for f in m if m[f][0] == st] for st in ('miss', 'absent')}
    say(f'{a.tag}: in the cache at NAS size:', tally({f: v for f, v in m.items() if v[0] == 'ok'}),
        f"| not loaded {len(bad['miss'])} {bad['miss'][:12]} | not on the NAS {len(bad['absent'])} {bad['absent'][:12]}",
        f'| room {room()/1e9:.2f} GB')
    if bad['miss']:
        sys.exit(1)
    say('COMPLETE')


def drop(files, a):
    named = collections.defaultdict(set)
    lists = [p for p in glob.glob(HOLDS + '*.tsv') if os.path.basename(p) != a.tag + '.tsv'] + a.keep
    for p in lists:
        for f in rows(p) & files:
            named[f].add(os.path.basename(p))
    busy = running_days()

    def one(f):
        c = size(dst(f))
        if c is None:
            return f, 'not cached', 0
        if named.get(f):
            return f, 'kept: named by ' + ','.join(sorted(named[f])), c
        d = dt.date.fromisoformat(f[2])
        if any(b - dt.timedelta(5) <= d <= b + dt.timedelta(14) for b in busy):
            return f, 'kept: a running replay is near this day', c
        if size(src(f)) != c:
            return f, 'kept: no NAS copy of the same size', c
        if a.go:
            os.remove(dst(f))
        return f, 'removed' if a.go else 'would remove', c

    with Pool(32) as e:
        res = list(e.map(one, sorted(files)))
    say(f'{a.tag}: {len(files)} files, checked against {len(lists)} lists:', tally({f: (st, b) for f, st, b in res}))
    if a.go:
        h = f'{HOLDS}{a.tag}.tsv'
        if os.path.exists(h):       # the tag lets go of these files; another list still protects the ones it names
            wait = {f for f, st, _ in res if st.startswith('kept') and 'named by' not in st}
            left = (rows(h) - files) | wait
            if left:
                with open(h, 'w') as o:
                    o.write('kind\tticker\tday\n' + ''.join('\t'.join(f) + '\n' for f in sorted(left)))
            else:
                os.remove(h)
        time.sleep(0 if os.environ.get('TL_ROOM') else 20)      # ZFS shows the space late
        say(f'room {room()/1e9:.2f} GB')


def on_server7(a):
    """Run this same command on server7, where the new cache is a local disk. Lists outside the NAS are copied over first."""
    ssh = ['ssh', '-p', '4999', 'ben@192.168.0.90']

    def there(p):
        p = os.path.abspath(p)
        if p.startswith('/mnt/nas/'):
            return p
        q = '/tmp/tape_list/' + hashlib.sha256(open(p, 'rb').read()).hexdigest()[:16] + '.tsv'
        sp.run(ssh + [f'mkdir -p /tmp/tape_list && cat > {q}'], stdin=open(p), check=True)
        return q
    c = ['env', 'TL_VOL=s7n1', 'TL_HERE=1']
    if a.mode == 'drop':
        c.append('TL_BUSY=' + ','.join(sorted({d.isoformat() for d in running_days()})))
    c += ['python3', os.path.abspath(__file__), a.mode]
    if a.mode != 'holds':
        c += [there(a.list), '--tag', a.tag, '--mbps', str(a.mbps), '--floor', str(a.floor)] + (['--go'] if a.go else [])
        c += ['--keep'] + [there(p) for p in a.keep] if a.keep else []
    sys.exit(sp.run(ssh + [shlex.join(c)]).returncode)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('mode', choices=('check', 'load', 'drop', 'holds'))
    p.add_argument('list', nargs='?')
    p.add_argument('--tag')
    p.add_argument('--sha')
    p.add_argument('--go', action='store_true')
    p.add_argument('--mbps', type=float, default=40)
    p.add_argument('--floor', type=float, default=1, help='GB that stay free; below 1 only with quantum-navigator\'s word')
    p.add_argument('--keep', nargs='*', default=[])
    a = p.parse_args()
    away = VOL == 's7n1' and not os.environ.get('TL_HERE') and not os.environ.get('TL_CACHE')
    if a.mode == 'holds' and away:
        on_server7(a)
    if a.mode == 'holds':
        for h in sorted(glob.glob(HOLDS + '*.tsv')):
            print(os.path.basename(h)[:-4], tally(scan(rows(h))))
        return
    if not a.list or not re.fullmatch(r'[\w.-]+', a.tag or ''):
        p.error('a list and --tag NAME are needed')
    got = hashlib.sha256(open(a.list, 'rb').read()).hexdigest()
    if a.sha and not got.startswith(a.sha):
        sys.exit(f'sha256 is {got}, not {a.sha}: nothing done')
    if away:
        on_server7(a)
    (drop if a.mode == 'drop' else load)(rows(a.list), a)


if __name__ == '__main__':
    main()
