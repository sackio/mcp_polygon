"""Shared name regex + class for levinv_etfs / levinv_etfs_hist (rl levinv_etfs.py method: errs wide)."""
import re
PAT = re.compile(r"\b(\d(\.\d+)?x|-\d(\.\d+)?x|ultra(pro|short)?|bear|bull|inverse|short|leveraged|"
                 r"daily (target|2x|3x)|2x|3x|-1x|-2x|-3x)\b", re.I)
NOT_LEV = re.compile(r"short[- ]?(term|duration|maturity|dated)|ultra[- ]?short (bond|income|duration|"
                     r"term|treasury|municipal|muni)", re.I)
MARK = re.compile(r"\b(-?\d(\.\d+)?x|bear|inverse|leveraged|proshares ultra|ultrapro|vix)\b", re.I)
VOL = re.compile(r"\b(vix|volatility|vstoxx|vol)\b", re.I)
VOLNAME = re.compile(r"\b(vix|vstoxx)\b|volatility (etn|index|futures|short|premium)|short[- ]term futures", re.I)
INV = re.compile(r"\b(bear|inverse|ultrashort|short|-\d(\.\d+)?x)\b", re.I)
def hit(nm):   # identical to the pre-11-24 levinv_etfs.py match (VIX ETNs already match via short/inverse)
    nm = nm if isinstance(nm, str) else ''   # null = None or NaN, by pandas version
    return bool(PAT.search(nm)) and not (NOT_LEV.search(nm) and not MARK.search(nm))
def klass(nm):
    """vol (volatility products, either direction) > inv > lev; None when the name is unknown."""
    if not isinstance(nm, str) or not nm: return None
    if VOLNAME.search(nm): return 'vol'
    if INV.search(nm) and not (NOT_LEV.search(nm) and not MARK.search(nm)): return 'inv'
    return 'lev'
