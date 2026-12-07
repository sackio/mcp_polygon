#!/usr/bin/env python3
"""sec_first_filing: first EDGAR filing per CIK from SEC's nightly submissions.zip.

Usage: sec_first_filing.py <out_dir>   (env SCRATCH = worker-local scratch dir)

Downloads https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip to
$SCRATCH, streams every member without extracting (CIK##########.json carries
filings.recent; CIK##########-submissions-NNN.json carries older pages), and writes
<out_dir>/sec_first_filing.parquet with one row per CIK:
  cik (int), name, first_filing_date, first_form, n_filings, pre_edgar
pre_edgar = first_filing_date <= 1996-05-31: electronic filing was phased in 1993..May 1996,
so for those CIKs the first EDGAR filing is NOT the first filing ("pre-EDGAR, unknown").
The zip is deleted on exit. plan:P20 (navigator-8 (2b), quantum-navigator b8705392).
"""
import json, os, re, sys, time, urllib.request, zipfile
import pyarrow as pa, pyarrow.parquet as pq

URL = "https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip"
UA = "personal-research data-client admin@example.invalid"  # SEC asks for a UA; generic, no personal data
PRE_EDGAR = "1996-05-31"


def download(dst):
    req = urllib.request.Request(URL, headers={"User-Agent": UA, "Accept-Encoding": "identity"})
    t = time.time()
    with urllib.request.urlopen(req, timeout=120) as r, open(dst, "wb") as f:
        n = 0
        while True:
            b = r.read(1 << 22)
            if not b:
                break
            f.write(b); n += len(b)
    print(f"downloaded {n/1e9:.2f} GB in {time.time()-t:.0f}s", flush=True)


def main():
    out = sys.argv[1]
    scratch = os.environ.get("SCRATCH", "/tmp")
    z = os.path.join(scratch, "submissions.zip")
    if not os.path.exists(z):
        download(z)
    first, name, nfil = {}, {}, {}
    rx = re.compile(r"CIK(\d{10})(?:-submissions-\d+)?\.json$")
    try:
        with zipfile.ZipFile(z) as zf:
            members = zf.namelist()
            print("members", len(members), flush=True)
            for i, m in enumerate(members):
                mm = rx.search(m)
                if not mm:
                    continue
                cik = int(mm.group(1))
                d = json.loads(zf.read(m))
                if "filings" in d:  # main file
                    name[cik] = d.get("name")
                    d = d["filings"].get("recent", {})
                dates, forms = d.get("filingDate") or [], d.get("form") or []
                nfil[cik] = nfil.get(cik, 0) + len(dates)
                for dt, fm in zip(dates, forms):
                    if dt and (cik not in first or dt < first[cik][0]):
                        first[cik] = (dt, fm)
                if i % 100000 == 0:
                    print(i, len(first), flush=True)
    finally:
        os.remove(z)
    ciks = sorted(first)
    t = pa.table({
        "cik": pa.array(ciks, pa.int64()),
        "name": [name.get(c) for c in ciks],
        "first_filing_date": [first[c][0] for c in ciks],
        "first_form": [first[c][1] for c in ciks],
        "n_filings": pa.array([nfil.get(c, 0) for c in ciks], pa.int32()),
        "pre_edgar": [first[c][0] <= PRE_EDGAR for c in ciks],
    })
    os.makedirs(out, exist_ok=True)
    tmp = os.path.join(out, "sec_first_filing.parquet.tmp")
    pq.write_table(t, tmp)
    os.replace(tmp, os.path.join(out, "sec_first_filing.parquet"))
    print("ciks", len(ciks), "pre_edgar", sum(t.column("pre_edgar").to_pylist()), flush=True)


if __name__ == "__main__":
    main()
