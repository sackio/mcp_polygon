"""Mirror the registry files lab jobs read per run (catalog.json, registry_v0.json) to data/refdata/_registry/, which is
the fast6c refdata volume (192.168.1.236:/mnt/fast6c/massive-refdata/_registry) from the 12-19 switch on, so readers stop
reading data/registry on the NAS (quantum-data massive/pw2, Ben #system 12-18). Copies only when bytes differ; tmp + rename,
so a reader never sees a partial file. Run by massive-loop row registry_mirror."""
import filecmp, os, shutil, sys
REG = os.path.dirname(os.path.abspath(__file__)) if os.path.basename(os.path.dirname(os.path.abspath(__file__))) == 'registry' \
    else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DST = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(REG), 'refdata', '_registry')
FILES = ('catalog.json', 'registry_v0.json')


def main():
    os.makedirs(DST, exist_ok=True)
    for f in FILES:
        src, dst = os.path.join(REG, f), os.path.join(DST, f)
        if os.path.exists(dst) and filecmp.cmp(src, dst, shallow=False):
            continue
        tmp = dst + '.tmp%d' % os.getpid()
        shutil.copyfile(src, tmp); shutil.copystat(src, tmp); os.replace(tmp, dst)
        print('mirrored', f, os.path.getsize(dst), flush=True)


if __name__ == '__main__':
    main()
