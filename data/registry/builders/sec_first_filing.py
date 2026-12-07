#!/usr/bin/env python3
"""sec_first_filing: first EDGAR filing per CIK from SEC's nightly submissions.zip.

Usage: sec_first_filing.py <out_dir>   (env SCRATCH = worker-local scratch dir)

Downloads https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip to
$SCRATCH, streams every member without extracting (CIK##########.json carries
filings.recent; CIK##########-submissions-NNN.json carries older pages), and writes
<out_dir>/sec_first_filing.parquet with one row per CIK:
  cik (int), name, first_filing_date, first_form, n_filings, pre_edgar, last_filing_date, first_periodic_date, first_periodic_form
  (first 10-K/10-Q/20-F/40-F/N-CSR/NPORT-P/... report; null if none), first_listing_date (8-A12B/8-A12G), first_effect_date (EFFECT/424B*/497*)
and <out_dir>/sec_cik_names.parquet: cik, name, name_from, name_to, kind (current | former, from formerNames) for CIK recovery by filer name.
pre_edgar = first_filing_date <= 1996-05-31: electronic filing was phased in 1993..May 1996,
so for those CIKs the first EDGAR filing is NOT the first filing ("pre-EDGAR, unknown").
The zip is deleted on exit. plan:P20 (navigator-8 (2b), quantum-navigator b8705392).
"""
import json, os, re, sys, time, urllib.request, zipfile
import pyarrow as pa, pyarrow.parquet as pq

URL = "https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip"
UA = "personal-research data-client admin@example.invalid"  # SEC asks for a UA; generic, no personal data
PRE_EDGAR = "1996-05-31"
# periodic reports: a CIK that has filed one is an operating registrant, not a registration-only shell (DIS: holdco 1744489 filed S-4s from
# 2018-06-25, its first 10-Q in 2019; quantum-navigator 12-07 spot check)
PERIODIC = {"10-K", "10-Q", "10-K405", "10-KSB", "10-QSB", "10-KT", "10-QT", "20-F", "40-F", "N-CSR", "N-CSRS", "N-Q", "NPORT-P", "N-30D", "N-30B-2", "ARS"}
LISTING = {"8-A12B", "8-A12G", "8-K12B", "8-K12G3"}   # registration of a class on an exchange / under 12(g); 8-K12B/12G3 = successor issuer (DIS 1744489 2019-03-20)
EFFECT = {"EFFECT", "424B1", "424B2", "424B3", "424B4", "424B5", "497", "497K"}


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
    first, name, nfil, last, names, per = {}, {}, {}, {}, [], {}
    lst, eff = {}, {}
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
                    names.append((cik, d.get("name"), None, None, "current"))
                    for fn in d.get("formerNames") or []:
                        names.append((cik, fn.get("name"), (fn.get("from") or "")[:10] or None, (fn.get("to") or "")[:10] or None, "former"))
                    d = d["filings"].get("recent", {})
                dates, forms = d.get("filingDate") or [], d.get("form") or []
                nfil[cik] = nfil.get(cik, 0) + len(dates)
                for dt, fm in zip(dates, forms):
                    if dt and (cik not in first or dt < first[cik][0]):
                        first[cik] = (dt, fm)
                    if dt and fm in PERIODIC and (cik not in per or dt < per[cik][0]):
                        per[cik] = (dt, fm)
                    for S_, D_ in ((LISTING, lst), (EFFECT, eff)):
                        if dt and fm in S_ and (cik not in D_ or dt < D_[cik]):
                            D_[cik] = dt
                    if dt and dt > last.get(cik, ""):
                        last[cik] = dt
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
        "last_filing_date": [last.get(c) for c in ciks],
        "first_periodic_date": [per.get(c, (None, None))[0] for c in ciks],
        "first_periodic_form": [per.get(c, (None, None))[1] for c in ciks],
        "first_listing_date": [lst.get(c) for c in ciks],
        "first_effect_date": [eff.get(c) for c in ciks],
    })
    nt = pa.table({"cik": pa.array([r[0] for r in names], pa.int64()), "name": [r[1] for r in names],
                   "name_from": [r[2] for r in names], "name_to": [r[3] for r in names], "kind": [r[4] for r in names]})
    os.makedirs(out, exist_ok=True)
    tmp = os.path.join(out, "sec_first_filing.parquet.tmp")
    pq.write_table(t, tmp)
    os.replace(tmp, os.path.join(out, "sec_first_filing.parquet"))
    pq.write_table(nt, tmp); os.replace(tmp, os.path.join(out, "sec_cik_names.parquet"))
    print("ciks", len(ciks), "pre_edgar", sum(t.column("pre_edgar").to_pylist()), flush=True)


if __name__ == "__main__":
    main()
