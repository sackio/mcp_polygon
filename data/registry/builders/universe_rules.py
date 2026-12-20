#!/usr/bin/env python3
"""universe_rules_v1: named universe-screen rules as data, so qf-library rows only name them (Ben, #quantum-navigator 2026-12-10
13:36: "library can't have data hidden in it"; qf-library lib/xsect-universe-def 26100dff3 + e478a644b). plan:P20

One row per (name, available_at): name, kind ('security_type' | 'symbol'), decl (JSON, exactly the qf-library declaration:
SecurityTypeDecl {fund_types, stock_types, fund_name_pattern, excluded_symbol_pattern} or SymbolDecl {require_pattern?,
exclude_patterns?}, both deny_unknown_fields), source (repo@sha path:lines the values were copied from, verbatim), note, available_at.

A rule is a book parameter, not an observation of the market: the same values declared inline in a row carry no stamp. So the first
version of each rule is stamped at FLOOR and is visible to every replay. A CHANGE to a rule is a new row stamped at the time it is
written (never an edit of an old row), and the old row stays: latest_per [name].
Usage: universe_rules.py [--out PATH]"""
import argparse, json, os, sys
import pandas as pd

FLOOR = pd.Timestamp('2000-01-01T00:00:00-05:00').tz_convert('UTC')   # 00:00 ET: build_versions keeps event_time >= pit_from 00:00 ET - 1h; 00:00Z (= 12-31 19:00 ET) was cut, store held 0 rules (12-20)
TD = 'tradedesk@d105f4dc99'
RULES = [
    dict(name='PMGAPREVERT_SECURITY_TYPE', kind='security_type',
         decl={'fund_types': ['ETF', 'ETN', 'FUND', 'PFD', 'WARRANT', 'UNIT', 'RIGHT', 'SP', 'INDEX', 'ETS', 'ETV'],
               'stock_types': ['CS', 'ADRC'],
               'fund_name_pattern': r'(?i)\b(ETF|ETN|Trust|Fund|Shares|ProShares|iShares|Direxion|Index|Ultra|Notes due|Warrant|Rights?)\b',
               'excluded_symbol_pattern': r'\.PR|\.WS|\.U$|\.UN$|\.RT|\.W$|\.WI$|[a-z]'},
         source=f'{TD} projects/youtube-corpus/src/book_pmgaprevert.py:147-150,202 (rule line 209)',
         note='fund = ever a fund type, or a fund-like name while never CS/ADRC (= qf-library SecurityTypeRule::is_fund)'),
    dict(name='RSPERSIST_SECURITY_TYPE', kind='security_type',
         decl={'fund_types': ['ETF', 'ETN', 'ETS', 'ETV', 'FUND', 'PFD', 'WARRANT', 'RIGHT', 'UNIT', 'SP', 'NYRS', 'INDEX', 'BASKET',
                              'ADRP', 'ADRW', 'ADRR', 'ADRC_W'],
               'stock_types': [],
               'fund_name_pattern': r'(?i)\b(?:ETF|ETN|Trust|Fund|Shares|ProShares|iShares|Direxion|Index|Ultra)\b',
               'excluded_symbol_pattern': r'\.PR|\.WS|\.WT|\.U$|\.RT|\.UN$|[a-z]$|^Z[A-Z]ZZT$|^ZTEST$|^ZXZZT',
               'name_rule': 'when_type_missing'},
         source=f'{TD} projects/youtube-corpus/src/book_rspersist.py:97-100 (rule line 183)',
         note='name_rule when_type_missing (qf-library c62481d5b) = the script rule (line 183): excluded = CURRENT type in fund_types, '
              'or type missing and the name matches; stock_types unread, so empty'),
    dict(name='REV0935_SYMBOL', kind='symbol', decl={'require_pattern': r'^[A-Z]{1,5}$'},
         source=f'{TD} projects/medallion/src/book_rev0935.py:137 (fullmatch)', note='anchored here; the script uses fullmatch'),
    dict(name='CAMR4FADE_SYMBOL', kind='symbol',
         decl={'exclude_patterns': [r'^(Z[A-Z]ZZT|ZTEST)$', r'(\.PR[A-Z]*|\.WS[A-Z]*|\.U|\.RT|p|w)$']},
         source=f'{TD} projects/youtube-corpus/src/book_camr4fade.py:81-82', note=''),
]


def build():
    d = pd.DataFrame(RULES)
    assert d.name.is_unique
    d['decl'] = d.decl.map(lambda x: json.dumps(x, ensure_ascii=False, sort_keys=True))
    d['available_at'] = pd.Series([FLOOR] * len(d), dtype='datetime64[ns, UTC]')
    return d[['name', 'kind', 'decl', 'source', 'note', 'available_at']]


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--out', default=os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'refdata', 'universe_rules_v1.parquet'))
    a = ap.parse_args()
    d = build()
    tmp = a.out + '.tmp'
    d.to_parquet(tmp, index=False); os.replace(tmp, a.out)
    print(f'{len(d)} rules -> {os.path.abspath(a.out)}', file=sys.stderr)
