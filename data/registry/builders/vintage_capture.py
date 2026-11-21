#!/usr/bin/env python3
"""Vintage capture for datasets whose SOURCE restates history (engine plan Track A, quantum-navigator 11-21).

Only time fills a vintage store, so this copies each listed dataset's file whenever its bytes change:
  data/refdata/_vintages/<name>/<captured_utc YYYYmmddTHHMMZ>.<ext>   (NAS tier: an only-copy, not re-creatable)
plus one line per capture in data/refdata/_vintages/<name>/index.tsv  (captured_utc, src_mtime_utc, bytes, sha256).
A capture is "known at" its captured_utc, never earlier: the src mtime is recorded but is not proof of availability.

List: data/registry/vintage_capture.tsv (name, revision_class, note). revision_class is 'unconfirmed' until the
series is checked; a vintage of an unconfirmed series is still kept, but nothing may treat it as PIT-certified.
Change detection is size+mtime first, sha256 only when those moved, so an unchanged day reads nothing.
Usage: vintage_capture.py [--dry-run]
"""
import csv, hashlib, json, os, shutil, sys, time

REPO = '/mnt/nas/data/code/forks/mcp_polygon'
OUT = os.path.join(REPO, 'data/refdata/_vintages')
LIST = os.path.join(REPO, 'data/registry/vintage_capture.tsv')
DRY = '--dry-run' in sys.argv


def sha(p):
    h = hashlib.sha256()
    with open(p, 'rb') as f:
        for b in iter(lambda: f.read(1 << 22), b''): h.update(b)
    return h.hexdigest()


def main():
    cat = {x['name']: x for x in json.load(open(os.path.join(REPO, 'data/registry/catalog.json')))['datasets']}
    rows = [r for r in csv.DictReader(open(LIST), delimiter='\t') if r['name'] and not r['name'].startswith('#')]
    now = time.strftime('%Y%m%dT%H%MZ', time.gmtime())
    took = skipped = err = 0
    for r in rows:
        n = r['name']; p = (cat.get(n) or {}).get('path')
        if not p or not os.path.isfile(p):
            print('ERR', n, 'no file', p); err += 1; continue
        d = os.path.join(OUT, n); ix = os.path.join(d, 'index.tsv')
        st = os.stat(p); mt = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(st.st_mtime))
        last = None
        if os.path.exists(ix):
            with open(ix) as f:
                ls = [l.rstrip('\n').split('\t') for l in f if l.strip() and not l.startswith('captured')]
            last = ls[-1] if ls else None
        if last and last[1] == mt and last[2] == str(st.st_size):
            skipped += 1; continue
        h = sha(p)
        if last and last[3] == h:
            skipped += 1; continue
        ext = os.path.splitext(p)[1] or '.bin'
        dst = os.path.join(d, now + ext)
        print('CAPTURE', n, st.st_size, mt, h[:12], '->', dst)
        if DRY: took += 1; continue
        os.makedirs(d, exist_ok=True)
        if os.path.exists(dst):   # captured_utc is minute-grained: a second run in the same minute must not overwrite
            print('ERR', n, 'vintage exists', dst); err += 1; continue
        shutil.copyfile(p, dst + '.tmp'); os.chmod(dst + '.tmp', 0o444); os.replace(dst + '.tmp', dst)
        if sha(dst) != h:  # the source moved under us: drop this capture, next run retries
            os.remove(dst); print('ERR', n, 'source changed during copy'); err += 1; continue
        new = not os.path.exists(ix)
        with open(ix, 'a') as f:
            if new: f.write('captured_utc\tsrc_mtime_utc\tbytes\tsha256\n')
            f.write(f'{now}\t{mt}\t{st.st_size}\t{h}\n')
        took += 1
    print(f'VINTAGE_CAPTURE captured={took} unchanged={skipped} errors={err} listed={len(rows)}')
    sys.exit(1 if err else 0)


if __name__ == '__main__':
    main()
