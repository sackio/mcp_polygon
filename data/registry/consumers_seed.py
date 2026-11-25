#!/usr/bin/env python3
"""P1 seed: one consumer file (engine consumer-file v0) per book label in the intake.

Run from the repo root:
    python3 data/registry/consumers_seed.py [--check BIN] [--workloads wl.json]

Inputs (all read-only):
  data/registry/intake/*.tsv                 declared reads, one row per (books, input)
  data/registry/intake/_status/_BOOK_SPECS.tsv   engine bar specs per book
  data/registry/intake/_status/_BOOK_UNIVERSES.tsv
  data/registry/registry_v0.json             the catalog check reads
  data/registry/rest_endpoints.json, accounts.json
  --workloads: `kubectl get cronjobs,deployments -A -o json` (for `runs`; optional)
  --subscriptions: engine census subscriptions.tsv (one consumer per pod: `book=` label, else `app=`, else pod name minus its hash; bar rows only (ubar ids are not spec ids),
                   other surfaces need params/input the census lacks -> gaps)
  --lab-reads: intake/_status/_LAB_READS.tsv (one consumer per lab thread, replay, lookup rows)

Writes data/registry/consumers/<label>.json for every intake book, then runs
registry-check over all of them.  Every refused item is removed from its file and
written to data/registry/consumers_gaps.tsv with the refusal name, and the check is re-run until
it exits 0.  Nothing is dropped silently: _GAPS.tsv also holds every intake row that
could not be expressed at all (no catalog dataset, a desk-made input, ...).
Hand-made files (seed.json marker absent) are never overwritten.
"""
import argparse, csv, glob, json, os, re, subprocess, sys, collections as C

R = 'data/registry'
OUT = f'{R}/consumers'
REVIEW_BY = '2027-02-23'
LABEL = re.compile(r'^[a-z0-9][a-z0-9._-]{0,80}$')
POD_HASH = re.compile(r'(-[0-9a-f]{8,10})?(-[0-9]{6,})?-[a-z0-9]{5}$|-[0-9]+$')  # deployment/job/statefulset suffix
TICK = re.compile(r'^[A-Z][A-Z0-9.\-]{0,9}$')


def labels(cell):
    return [b.strip() for b in (cell or '').split(',') if b.strip() and b.strip() != '-']


def load_runs(path):
    """label -> sorted cron lines, from CronJobs labelled book=<label> or named <label>."""
    if not path or not os.path.exists(path):
        return {}
    runs = C.defaultdict(set)
    for it in json.load(open(path))['items']:
        md = it['metadata']
        keys = {md.get('labels', {}).get('book'), md['name']}
        if it['kind'] == 'CronJob':
            tz = it['spec'].get('timeZone') or 'UTC'
            line = f"{it['spec']['schedule']} {'ET' if tz == 'America/New_York' else tz}"
        else:
            line = 'stream'
        for k in keys:
            if k:
                runs[k].add(line)
    return runs


def build(args):
    cat = json.load(open(f'{R}/registry_v0.json'))
    pub = {e['name']: e['publisher'] for e in cat['datasets']}
    rest_paths = {e['path'] for e in json.load(open(f'{R}/rest_endpoints.json'))}
    runs = load_runs(args.workloads)
    books = C.defaultdict(lambda: {'owners': C.Counter(), 'modes': set(), 'lookup': set(),
                                   'rest': set(), 'bars': set(), 'ind': set(), 'wild': False, 'keys': None, 'runs': None})
    gaps = []
    for f in sorted(glob.glob(f'{R}/intake/*.tsv')):
        stem = os.path.basename(f)[:-4]
        if stem.startswith('_'):
            continue
        for i, r in enumerate(csv.DictReader(open(f), delimiter='\t'), 2):
            bl = labels(r.get('book_label'))
            for b in bl:
                if not LABEL.match(b):
                    gaps.append((b, stem, i, 'BadLabel', b))
                    continue
                bk = books[b]
                bk['owners'][stem] += 1
                m = (r.get('mode') or '').strip().split(' ')[0]
                if m in ('live', 'replay', 'both'):
                    bk['modes'].add(m)
                d = (r.get('dataset_id') or '').strip()
                ep = (r.get('rest_endpoint') or '').strip()
                if d in pub:
                    bk['lookup'].add(f'{pub[d]}/{d}')
                elif ep and ep != '-':
                    bk['rest'].add(ep)
                elif d not in ('', '-'):
                    gaps.append((b, stem, i, 'NotInCatalog', d))
                else:
                    gaps.append((b, stem, i, 'NoDatasetId', (r.get('path') or r.get('writer') or '-')[:120]))
                if ep and ep != '-' and d in pub:
                    bk['rest'].add(ep)
    wire = C.defaultdict(set)   # (asset, ticker) -> {(indicator_key, bar_spec_id)} seen on the wire (tools/indicator_wire_sample.py)
    if args.indicator_pairs:
        for r in csv.DictReader(open(args.indicator_pairs), delimiter='\t'):
            wire[(r['asset'], r['ticker'])].add((r['indicator_key'], r['bar_spec_id']))
    if args.subscriptions:
        for i, r in enumerate(csv.DictReader(open(args.subscriptions), delimiter='\t'), 2):
            lab = dict(kv.split('=', 1) for kv in (r.get('pod_labels') or '').split(',') if '=' in kv)
            cn = (r.get('client_name') or '').strip()
            app = (lab.get('book') or lab.get('app') or POD_HASH.sub('', r.get('pod') or '')
                   or POD_HASH.sub('', cn.split('@')[-1]))   # no pod row: NATS client name (`svc@<pod>` or a name)
            if not app or not LABEL.match(app):
                gaps.append((app or '-', 'subscriptions', i, 'BadLabel', r.get('client_ip') or '-'))
                continue
            bk = books[app]
            bk['owners'][r.get('namespace') or 'nats-client'] += 1
            bk['modes'].add('live')
            bk['runs'] = 'stream'
            sp, sf = (r.get('spec_id') or '').strip(), (r.get('surface') or '').strip()
            subj = (r.get('subject') or '').split('.')
            if sf == 'bar' and sp:
                bk['bars'].add(sp)
            elif sf == 'indicator' and args.indicator_pairs and len(subj) >= 5 and subj[2] == 'indicator':
                k, tk = subj[3], '.'.join(subj[4:])   # thread-quantum-engine-2 11-25: one row per (indicator_key, bar_spec_id) read
                tks = [x for x in wire if x[0] == subj[1]] if tk in ('*', '>') else [(subj[1], tk)]
                got = {pr for x in tks for pr in wire.get(x, ()) if k in ('*', '>') or pr[0] == k}
                if k in ('*', '>') or tk in ('*', '>'):
                    bk['wild'] = True
                if got:
                    bk['ind'] |= got
                else:
                    gaps.append((app, r.get('namespace') or 'nats-client', i, 'NotOnWire', r.get('subject')))
            else:
                gaps.append((app, r.get('namespace') or 'nats-client', i, 'SurfaceParamsUnknown', f'{sf}:{sp or "-"}'))
    if args.lab_reads:
        for i, r in enumerate(csv.DictReader(open(args.lab_reads), delimiter='\t'), 2):
            b = r['lab_thread'].strip()
            b = b if b.startswith('thread-') else 'thread-quantum-' + b
            bk = books[b]
            bk['owners'][b] += 1
            bk['modes'].add('replay')
            d = (r.get('dataset_id') or '').strip()
            if d in pub:
                bk['lookup'].add(f'{pub[d]}/{d}')
            else:
                gaps.append((b, '_LAB_READS', i, 'NotInCatalog' if d not in ('', '-', 'LAB-OWN') else 'NoDatasetId', d or '-'))
    for r in csv.DictReader(open(f'{R}/intake/_status/_BOOK_SPECS.tsv'), delimiter='\t'):
        b = r['label']
        if b not in books:
            continue
        if r['kind'] in ('bar', 'raw'):
            books[b]['bars'].add(r['spec_id'])
        else:
            gaps.append((b, r['desk_file'][:-4], 0, 'SurfaceParamsUnknown', r['spec_id']))
    for r in csv.DictReader(open(f'{R}/intake/_status/_BOOK_UNIVERSES.tsv'), delimiter='\t'):
        if r['label'] in books:
            toks = [t.strip() for t in r['universe'].split(',') if t.strip()]
            if toks and all(TICK.match(t) for t in toks):
                books[r['label']]['keys'] = sorted(set(toks))
    accounts = json.load(open(f'{R}/accounts.json'))
    files = {}
    for b, bk in sorted(books.items()):
        modes = bk['modes']
        mode = 'both' if not modes or 'both' in modes or modes == {'live', 'replay'} else modes.pop()
        rl = sorted(runs.get(b, ())) or ([bk['runs']] if bk['runs'] else [])
        doc = {
            'consumer_version': 0,
            'consumer': b,
            'owner': bk['owners'].most_common(1)[0][0],
            'mode': mode,
            'runs': rl[0] if len(rl) == 1 else ('; '.join(rl) if rl else 'unconfirmed'),
            'keys': bk['keys'] or '*',
            'subscribe': [{'surface': s} for s in sorted(bk['bars'])] + [{'indicator': k, 'input': sp} for k, sp in sorted(bk['ind'])],
            'lookup': sorted(bk['lookup']),
            'rest': sorted(bk['rest']),
            'review_by': REVIEW_BY,
        }
        if b in accounts and b in accounts[b]:
            doc['trading'] = {'venue': 'alpaca-paper', 'account': b}
        if bk['wild'] and bk['ind']:
            doc['description'] = 'indicators declared from wire sample, wildcard subscription'
            gaps.append((b, doc['owner'], 0, 'WildcardKey', f"{len(bk['ind'])} pairs (info, not a refusal: owner should narrow)"))
        files[b] = doc
    return files, gaps


REF = re.compile(r'^(?P<who>[^:]+): (?P<kind>\w+): (?P<detail>.*)$')
ITEM = re.compile(r'`([^`]+)`')


def prune(doc, kind, detail):
    """Remove the item a refusal names; return the removed item or None (drop file)."""
    m = ITEM.search(detail)
    item = m.group(1) if m else None
    if item is None:
        return None
    for k in ('lookup', 'rest'):
        if item in doc[k]:
            doc[k].remove(item)
            return item
    hit = [s for s in doc['subscribe'] if s.get('surface') == item or s.get('label') == item or s.get('indicator') == item
           or f"{s.get('indicator')}@{s.get('input')}" == item or ('indicator' in s and s.get('input') == item)]   # 11-25: a refused bar spec used only as an indicator input
    if hit:   # an indicator key refused by name goes for every input it was declared with
        for s in hit[:None if any(x.get('indicator') for x in hit) else 1]:
            doc['subscribe'].remove(s)
        return item
    if 'trading' in doc and item in (doc['trading']['account'], doc['trading']['venue']):
        del doc['trading']
        return item
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--check', default='/mnt/fast/qf-lab-scratch/target/debug/registry-check')
    ap.add_argument('--workloads')
    ap.add_argument('--subscriptions')
    ap.add_argument('--lab-reads')
    ap.add_argument('--indicator-pairs', help='tools/indicator_wire_sample.py output (asset,ticker,indicator_key,bar_spec_id,n)')
    ap.add_argument('--union-registration', help='passed to registry-check (qe/reg-indicators) on the final clean run')
    args = ap.parse_args()
    files, gaps = build(args)
    if args.indicator_pairs:   # 11-25: check stops at the first refused bar spec per file, so prune-by-round never converges; probe every
        import tempfile          # distinct indicator key and input once, one file each, in a single check run, and filter before the loop
        keys = sorted({x['indicator'] for d in files.values() for x in d['subscribe'] if 'indicator' in x})
        ins = sorted({x['input'] for d in files.values() for x in d['subscribe'] if 'indicator' in x})
        okk, oki = keys[0] if keys else None, None
        with tempfile.TemporaryDirectory() as td:
            def probe(rows):
                ps = []
                for i, (k, sp) in enumerate(rows):
                    pth = f'{td}/p{i}.json'
                    json.dump({'consumer_version': 0, 'consumer': f'probe-{i}', 'owner': 'massive', 'mode': 'live', 'runs': 'unconfirmed', 'keys': '*',
                               'subscribe': [{'indicator': k, 'input': sp}], 'lookup': [], 'rest': [], 'review_by': REVIEW_BY}, open(pth, 'w'))
                    ps.append(pth)
                out = subprocess.run([args.check, '--catalog', f'{R}/registry_v0.json', '--rest', f'{R}/rest_endpoints.json',
                                      '--accounts', f'{R}/accounts.json', *ps], capture_output=True, text=True).stdout
                return {int(m['who'].split('-')[1]) for m in map(REF.match, out.splitlines()) if m and m['who'].startswith('probe-')}
            # inputs probed with one key the wire shows on most specs; keys probed with one input that passes
            from collections import Counter
            kc = Counter(x['indicator'] for d in files.values() for x in d['subscribe'] if 'indicator' in x)
            k0 = kc.most_common(1)[0][0] if kc else None
            bad_in = {ins[i] for i in probe([(k0, sp) for sp in ins])} if ins else set()
            good_in = next((sp for sp in ins if sp not in bad_in), None)
            bad_k = {keys[i] for i in probe([(k, good_in) for k in keys])} if keys and good_in else set()
        print(f'indicator probe: {len(bad_in)}/{len(ins)} inputs refused, {len(bad_k)}/{len(keys)} keys refused', file=sys.stderr)
        for b, d in files.items():
            for x in [x for x in d['subscribe'] if 'indicator' in x and (x['input'] in bad_in or x['indicator'] in bad_k)]:
                d['subscribe'].remove(x)
                gaps.append((b, d['owner'], 0, 'UnknownFunction', f"bar spec {x['input']}" if x['input'] in bad_in else f"indicator {x['indicator']}"))
    os.makedirs(OUT, exist_ok=True)
    hand = {os.path.basename(p)[:-5] for p in glob.glob(f'{OUT}/*.json')} - set(
        json.load(open(f'{R}/consumers_seeded.json')) if os.path.exists(f'{R}/consumers_seeded.json') else [])
    for b in hand & set(files):
        del files[b]
    dropped = {}
    for rnd in range(80):
        for b, d in files.items():
            with open(f'{OUT}/{b}.json', 'w') as fh:
                fh.write(json.dumps(d, indent=1, ensure_ascii=False) + '\n')
        paths = [f'{OUT}/{b}.json' for b in sorted(files)] + [f'{OUT}/{b}.json' for b in sorted(hand)]
        p = subprocess.run([args.check, '--catalog', f'{R}/registry_v0.json', '--rest', f'{R}/rest_endpoints.json',
                            '--accounts', f'{R}/accounts.json', *paths], capture_output=True, text=True)
        if p.returncode == 0:
            if args.union_registration:
                u = subprocess.run([args.check, '--catalog', f'{R}/registry_v0.json', '--rest', f'{R}/rest_endpoints.json',
                                    '--accounts', f'{R}/accounts.json', '--union-registration', args.union_registration, *paths],
                                   capture_output=True, text=True)
                print('union-registration exit', u.returncode, u.stdout.strip()[-300:], u.stderr.strip()[-300:], file=sys.stderr)
            break
        if p.returncode != 1:
            sys.exit(f'check usage error: {p.stderr}')
        n = 0
        for line in p.stdout.splitlines():
            m = REF.match(line)
            if not m or m['who'] not in files:
                continue
            doc = files[m['who']]
            got = prune(doc, m['kind'], m['detail'])
            if got is None:
                dropped[m['who']] = (m['kind'], m['detail'])
                del files[m['who']]
                os.remove(f'{OUT}/{m["who"]}.json')
            else:
                gaps.append((m['who'], doc['owner'], 0, m['kind'], got))
            n += 1
        print("round", rnd, "pruned", n, file=sys.stderr)
        if n == 0:
            sys.exit('check refused items this script cannot attribute:\n' + p.stdout[:4000])
    else:
        sys.exit('check did not converge in 80 rounds')
    with open(f'{R}/consumers_seeded.json', 'w') as fh:
        fh.write(json.dumps(sorted(files), indent=0) + '\n')
    with open(f'{R}/consumers_gaps.tsv', 'w') as fh:
        fh.write('consumer\towner\tintake_line\trefusal\titem\n')
        for g in sorted(set(gaps), key=lambda g: (g[0], g[3], str(g[4]))):
            fh.write('\t'.join(map(str, g)) + '\n')
        for b, (k, dt) in sorted(dropped.items()):
            fh.write(f'{b}\t-\t0\tFILE_DROPPED:{k}\t{dt}\n')
    rep = {'planned': len(files) + len(dropped), 'registered': len(files), 'files_dropped': len(dropped),
           'hand_made_kept': sorted(hand), 'check_rounds': rnd + 1, 'check': p.stdout.strip(),
           'gaps_by_refusal': dict(C.Counter(g[3] for g in set(gaps)).most_common()),
           'with_lookup': sum(1 for d in files.values() if d['lookup']),
           'with_rest': sum(1 for d in files.values() if d['rest']),
           'with_bars': sum(1 for d in files.values() if any('surface' in x for x in d['subscribe'])),
           'with_indicators': sum(1 for d in files.values() if any('indicator' in x for x in d['subscribe'])),
           'indicator_rows': sum(1 for d in files.values() for x in d['subscribe'] if 'indicator' in x),
           'runs_measured': sum(1 for d in files.values() if d['runs'] != 'unconfirmed'),
           'empty': sum(1 for d in files.values() if not (d['lookup'] or d['rest'] or d['subscribe']))}
    with open(f'{R}/consumers_seed_report.json', 'w') as fh:
        fh.write(json.dumps(rep, indent=1) + '\n')
    print(json.dumps(rep, indent=1))


if __name__ == '__main__':
    main()
