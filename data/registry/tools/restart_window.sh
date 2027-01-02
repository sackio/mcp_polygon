#!/usr/bin/env bash
# restart_window.sh publisher|store|live-log   exit 0: a restart may go; exit 3: refused. plan:P20
# publisher, store: refused 04:00-20:00 ET on NYSE session days (the live stock engine trades on them; quantum-navigator
#   8992a840, quantum-data massive/p24r). live-log: refused at ANY time, its restart loses every row of about 5 s for good and
#   coins trade all day (audit N326), until a new pod can record before the old one stops.
# Force, after telling that seat: RESTART_TOLD=thread-quantum-navigator-4. Test: RESTART_NOW="2027-01-04 10:00" (only with RESTART_TEST=1, never lets a real restart through).
set -u; what=${1:?publisher|store|live-log}; now=
[ "${RESTART_TEST:-}" = 1 ] && now=${RESTART_NOW:-}
[ -n "${RESTART_NOW:-}" ] && [ "${RESTART_TEST:-}" != 1 ] && { echo "RESTART_NOW needs RESTART_TEST=1" >&2; exit 3; }
if [ -n "$now" ]; then d=${now% *}; t=${now#* }; else d=$(TZ=America/New_York date +%F); t=$(TZ=America/New_York date +%H:%M); fi
why=
case $what in
  live-log) why="a live-log restart loses about 5 s of rows for good, at any hour" ;;
  publisher|store)
    if [[ ! $t < 04:00 && $t < 20:00 ]]; then
      # no calendar on this host: every weekday counts as a session day
      s=$(python3 -c 'import sys, pandas_market_calendars as m; d=sys.argv[1]; print(len(m.get_calendar("NYSE").schedule(d, d)))' "$d" 2>/dev/null) || s=
      case $s in 0) ;; 1) why="NYSE session day $d, $t ET, inside 04:00-20:00" ;;
        *) [ "$(date -d "$d" +%u)" -le 5 ] && why="weekday $d, $t ET, inside 04:00-20:00 (no market calendar here)" ;; esac
    fi ;;
  *) echo "publisher|store|live-log" >&2; exit 3 ;;
esac
[ -z "$why" ] && { [ -n "$now" ] && { echo "test: would pass"; exit 4; }; exit 0; }
[ -z "$now" ] && [ "${RESTART_TOLD:-}" = thread-quantum-navigator-4 ] && { echo "forced (told $RESTART_TOLD): $why" >&2; exit 0; }
echo "restart of $what refused: $why. Tell thread-quantum-navigator-4 first, then RESTART_TOLD=thread-quantum-navigator-4" >&2; exit 3
