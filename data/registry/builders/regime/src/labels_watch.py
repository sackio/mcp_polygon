"""08:30 ET weekday check that the 07:15 regime-labels run landed (coach 10-22 11:16, outage hardening: on 10-22 the
job sat Pending until 10:0x and every 09:15/09:40 reader used the prior day's label, unnoticed).
OK when each file below holds the previous XNYS session's row and that row's available_at has passed. Otherwise
DMs WATCH_TO (comma list of ATC seats) once and exits 1. Silent and exit 0 when fine. iv_* lag by design and are not checked.
  CronJob regime-labels-watch in src/k8s-regime-labels.yaml.
"""
import json
import os
import sys
import urllib.request

import exchange_calendars as xc
import pandas as pd

FILES = ["etf_trend_v1", "factor_v1", "macro_v1", "etf_trend_v2", "factor_v2", "macro_v2", "vix_v2"]
TO = os.environ.get("WATCH_TO", "thread-tradedesk-22,tradedesk,thread-tradedesk-25").split(",")
BROKER = "http://192.168.1.168:3030"
SHADOW_TO = ["thread-tradedesk-22"]
DAILY_SHADOWS = ["sector-rev-d1", "adv-overnight-r2"]   # unconditional every session; conditional shadows can't be missed-checked


def main():
    now = pd.Timestamp.now(tz="America/New_York")
    cal = xc.get_calendar("XNYS")
    want = cal.sessions_in_range(now.normalize().tz_localize(None) - pd.Timedelta(days=10),
                                 now.normalize().tz_localize(None) - pd.Timedelta(days=1))[-1]
    bad = []
    for n in FILES:
        p = f"data/regime_label_{n}.parquet"
        try:
            d = pd.read_parquet(p)
            last = pd.Timestamp(d.index[-1]).normalize().tz_localize(None)
            if last < want:
                bad.append(f"{n}: last row {last.date()}, want {want.date()}")
            elif "available_at" in d and pd.Timestamp(d.available_at.iloc[-1]) > now:
                bad.append(f"{n}: available_at {d.available_at.iloc[-1]} not yet passed")
        except Exception as e:
            bad.append(f"{n}: unreadable ({type(e).__name__}: {e})"[:200])
    # shadow staleness (check-in 11-09): regime-shadow (15:50 ET) must have logged the prior session, with every daily shadow present.
    try:
        got = {json.loads(x)["shadow"] for x in open("logs/shadow.jsonl") if f'"date": "{want.date()}"' in x}
        miss = sorted(set(DAILY_SHADOWS) - got)
        if miss:
            bad_sh = f"regime-shadow: no row for {want.date()} for {', '.join(miss)} (CronJob regime-shadow 15:50 ET; logged: {sorted(got) or 'none'})"
        else:
            bad_sh = ""
    except Exception as e:
        bad_sh = f"regime-shadow log unreadable ({type(e).__name__}: {e})"[:200]
    if bad_sh:
        print(bad_sh)
        post(SHADOW_TO, "regime shadow log stale", bad_sh)
    if not bad:
        print(f"{now:%Y-%m-%d %H:%M} labels ok, all hold {want.date()}")
        return 1 if bad_sh else 0
    msg = (f"regime_label_* NOT written for {want.date()} as of {now:%H:%M} ET (07:15 job regime-labels). "
           f"Readers: treat today's label as stale. {'; '.join(bad)}")
    print(msg)
    post(TO, "regime labels late", msg)
    return 1


def post(tos, subject, msg):
    for to in tos:
        try:
            req = urllib.request.Request(f"{BROKER}/messages", method="POST", headers={"Content-Type": "application/json"},
                                         data=json.dumps({"to": to.strip(), "from": "regime-labels-watch",
                                                          "subject": subject, "content": msg, "priority": "warning"}).encode())
            urllib.request.urlopen(req, timeout=30).read()
        except Exception as e:
            print(f"send to {to} failed: {e}")


if __name__ == "__main__":
    sys.exit(main())
