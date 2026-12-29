"""Datasets whose writer leaves a heartbeat: they are judged by it, not by the age of the last row (a quiet week has no rows).
build_catalog.py (status) and watchdog.py (every 30 min) both read this. mind 39a94510 / quantum-data 2a2ea6e5, 2026-12-29."""
import datetime, json, time

# name: (file, field holding the time of the last run that reached its source, seconds after which the writer is blind)
BEATS = {'mind_earnings_announcements': ('/mnt/nas/data/code/tradedesk/projects/earnings/data/announcements.heartbeat.json', 'checked_at', 600)}


def judge(name):
    """None: no heartbeat for this dataset. Else (ok, text)."""
    if name not in BEATS:
        return None
    path, field, limit = BEATS[name]
    for k in range(2):   # the writer may be replacing it
        try:
            with open(path) as f:
                at = datetime.datetime.fromisoformat(json.load(f)[field])
            age = (datetime.datetime.now(datetime.timezone.utc) - at).total_seconds()
            return age <= limit, 'heartbeat %s %s, %d s old (limit %d)' % (field, at.isoformat()[:19], age, limit)
        except Exception as x:
            err = '%s: %s' % (type(x).__name__, x)
            time.sleep(1)
    return False, 'heartbeat not readable: ' + err[:150]
