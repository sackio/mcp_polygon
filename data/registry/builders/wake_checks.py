#!/usr/bin/env python3
"""wake_checks: massive's daily checks as k8s CronJobs that wake the seat ONLY on a breach (quantum-navigator ASSIGN 12-02 13:04Z:
cut machine wakes; exit 0 = fine, 1 = breach). A breach fails the Job, and cluster failure-watch DMs massive. Nothing is DMed when fine.
  (mind_qa stays a broker wake: it reads server5-local /mnt/fast mind logs, not mounted in pods; tested 12-02)
  wake_checks.py macro42        after macro42_refresh.py (&&): macro42_signals_daily max(date) < previous XNYS session (refresh error fails first; auth failure -> DM thread-tradedesk-19)
  wake_checks.py watchdog       .cache/watchdog_status.json older than 90 min (the server5 watchdog cron is dead); posts the massive-data-watchdog-liveness-run sweep receipt when fresh
  wake_checks.py regen_triage   status.json STALE/MISSING names not in .cache/wake_checks/known_bad.txt; posts the massive-registry-daily-regen-run
                                sweep receipt when there is nothing new (known_bad.txt: one name per line, each with an owner already told)"""
import json, os, subprocess, sys, time, urllib.request
import pandas as pd
M = '/mnt/nas/data/code/forks/mcp_polygon'; R = M + '/data/registry'; C = M + '/.cache/wake_checks'


def prev_session(now=None):
    ss = pd.DatetimeIndex(sorted(json.load(open('/mnt/nas/data/quantum/refdata/calendar/us_equity_sessions.json'))['sessions']))
    t = (now or pd.Timestamp.now(tz='America/New_York')).tz_localize(None).normalize()
    return ss[ss < t][-1]


def mind_qa():
    p = subprocess.run([sys.executable, R + '/builders/mind_qa.py', 'daily'], capture_output=True, text=True, timeout=900, cwd=M)
    out = (p.stdout + p.stderr).strip(); print(out)
    return 0 if out.splitlines() and out.splitlines()[-1].startswith('MIND_QA OK') else 1


def macro42():
    """Run AFTER macro42_refresh.py in the same command (`macro42_refresh.py && wake_checks.py macro42`), so cron_gen mounts the
    refresh's own paths (its .gate credentials); a refresh failure already fails the Job via &&. Breach: signals max(date) < previous session."""
    mx = pd.read_parquet(M + '/data/refdata/macro42_signals_daily.parquet', columns=['date']).date.max()
    ps = prev_session()
    print('macro42_signals_daily max', mx, 'previous session', ps.date())
    return 0 if pd.Timestamp(mx).normalize() >= ps else 1


def watchdog():
    age = (time.time() - os.path.getmtime(M + '/.cache/watchdog_status.json')) / 60
    print(f'watchdog_status.json age {age:.0f} min')
    if age > 90: return 1
    body = json.dumps({'by': 'massive', 'summary': f'wake_checks watchdog: watchdog_status.json {age:.0f} min old, cron alive'}).encode()
    urllib.request.urlopen(urllib.request.Request('http://192.168.1.168:3030/sweeps/massive/massive-data-watchdog-liveness-run/done', body, {'Content-Type': 'application/json'}), timeout=30)
    return 0


def regen_triage():
    s = json.load(open(R + '/status.json'))
    bad = sorted(f"{d['name']}\t{d['status']}\t{d.get('owner', '')}" for d in s['datasets'] if d.get('status') in ('STALE', 'MISSING'))
    kp = C + '/known_bad.txt'; known = set(open(kp).read().split()) if os.path.exists(kp) else set()
    new = [b for b in bad if b.split('\t')[0] not in known]
    print('status.json generated', s.get('generated'), '| STALE/MISSING', len(bad), '| new', len(new))
    for b in bad: print(('NEW ' if b in new else 'known ') + b)
    if new: return 1
    body = json.dumps({'by': 'massive', 'summary': f"wake_checks regen_triage: {len(bad)} STALE/MISSING, all known ({', '.join(b.split(chr(9))[0] for b in bad) or 'none'}); status.json {s.get('generated')}"}).encode()
    urllib.request.urlopen(urllib.request.Request('http://192.168.1.168:3030/sweeps/massive/massive-registry-daily-regen-run/done', body, {'Content-Type': 'application/json'}), timeout=30)
    return 0


if __name__ == '__main__':
    os.makedirs(C, exist_ok=True)
    sys.exit({'mind_qa': mind_qa, 'macro42': macro42, 'watchdog': watchdog, 'regen_triage': regen_triage}[sys.argv[1]]())
