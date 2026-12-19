"""Mirror the registry files lab jobs read per run to data/refdata/_registry/, which is
the fast6c refdata volume (192.168.1.236:/mnt/fast6c/massive-refdata/_registry) from the 12-19 switch on, so readers stop
reading data/registry on the NAS (quantum-data massive/pw2, Ben #system 12-18). Copies only when bytes differ; tmp + rename,
so a reader never sees a partial file. Run by massive-loop row registry_mirror.
Set = what `sys.path.insert(_registry); from load import load` touches: load.py + visible.py (its import), asof.py (lab-10 imports it; reads _snapshots on the NAS by absolute path), catalog.json,
registry_v0.json, lane_state.json + revoked.json (replay lane checks), xnys_closures.txt (visible), and gens/<live gen>.json
(a run that pins the full 64-char gen). quantum-data massive/pw6 (lab-8, lab-10)."""
import filecmp, os, shutil, sys
REG = os.path.dirname(os.path.abspath(__file__)) if os.path.basename(os.path.dirname(os.path.abspath(__file__))) == 'registry' \
    else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DST = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(REG), 'refdata', '_registry')
FILES = ('catalog.json', 'registry_v0.json', 'load.py', 'visible.py', 'asof.py', 'lane_state.json', 'revoked.json', 'xnys_closures.txt')


def main():
    import json
    os.makedirs(os.path.join(DST, 'gens'), exist_ok=True)
    gen = json.load(open(os.path.join(REG, 'registry_v0.json')))['generation']
    for f in FILES + (os.path.join('gens', gen + '.json'),):
        src, dst = os.path.join(REG, f), os.path.join(DST, f)
        if os.path.exists(dst) and filecmp.cmp(src, dst, shallow=False):
            continue
        tmp = dst + '.tmp%d' % os.getpid()
        shutil.copyfile(src, tmp); shutil.copystat(src, tmp); os.replace(tmp, dst)
        print('mirrored', f, os.path.getsize(dst), flush=True)


if __name__ == '__main__':
    main()
