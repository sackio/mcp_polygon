"""Mirror the registry files lab jobs read per run to data/refdata/_registry/, which is
the fast6c refdata volume (192.168.1.236:/mnt/fast6c/massive-refdata/_registry) from the 12-19 switch on, so readers stop
reading data/registry on the NAS (quantum-data massive/pw2, Ben #system 12-18). Copies only when bytes differ; tmp + rename,
so a reader never sees a partial file. Run by massive-loop row registry_mirror.
Set = what `sys.path.insert(_registry); from load import load` touches: load.py + visible.py (its import), asof.py (lab-10 imports it; reads _snapshots on the NAS by absolute path), catalog.json,
registry_v0.json, lane_state.json + revoked.json (replay lane checks), xnys_closures.txt (visible), and gens/<live gen>.json
(a run that pins the full 64-char gen). quantum-data massive/pw6 (lab-8, lab-10).
12-20 (system bb1f68e3 part 3, plan:P20): also every gens/*.json (the replay door loads them all), tools/row_fields_gate.py and
receipts_row_fields/ (load() as-of reads need both), so mcp_polygon_server and massive_rest_proxy can read the registry here
instead of the NAS. Those are compared by size + mtime, not bytes (gens and receipts are written once), and copied at
<= 10 MB/s (system's NAS read limit), so the first run takes ~2 min for ~1 GB and later runs copy only new files."""
import filecmp, glob, os, shutil, sys, time
REG = os.path.dirname(os.path.abspath(__file__)) if os.path.basename(os.path.dirname(os.path.abspath(__file__))) == 'registry' \
    else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DST = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(REG), 'refdata', '_registry')
FILES = ('catalog.json', 'registry_v0.json', 'load.py', 'visible.py', 'asof.py', 'lane_state.json', 'revoked.json', 'xnys_closures.txt')


RATE = 10e6   # bytes/s


def _copy(src, dst, f):
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    tmp = dst + '.tmp%d' % os.getpid(); t0 = time.time()
    shutil.copyfile(src, tmp); shutil.copystat(src, tmp); os.replace(tmp, dst)
    n = os.path.getsize(dst); time.sleep(max(0.0, n / RATE - (time.time() - t0)))
    print('mirrored', f, n, flush=True)


def main():
    import json
    os.makedirs(os.path.join(DST, 'gens'), exist_ok=True)
    gen = json.load(open(os.path.join(REG, 'registry_v0.json')))['generation']
    for f in FILES + (os.path.join('gens', gen + '.json'),):
        src, dst = os.path.join(REG, f), os.path.join(DST, f)
        if os.path.exists(dst) and filecmp.cmp(src, dst, shallow=False):
            continue
        _copy(src, dst, f)
    once = [os.path.join('tools', 'row_fields_gate.py')] + \
        [os.path.relpath(p, REG) for p in sorted(glob.glob(os.path.join(REG, 'gens', '*.json')))] + \
        [os.path.relpath(p, REG) for p in sorted(glob.glob(os.path.join(REG, 'receipts_row_fields', '**', '*.json'), recursive=True))]
    for f in once:
        src, dst = os.path.join(REG, f), os.path.join(DST, f)
        st = os.stat(src)
        try:
            d = os.stat(dst)
            if (d.st_size, int(d.st_mtime)) == (st.st_size, int(st.st_mtime)): continue
        except OSError:
            pass
        _copy(src, dst, f)


if __name__ == '__main__':
    main()
