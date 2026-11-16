Regime labels, taken over from tradedesk/projects/regime (desk 22) on 2026-11-15 (Ben #tradedesk 17:38: data is centralized with massive).
src/ = regime_labels.py, regime_attr_states.py, labels_watch.py + their local imports (analog_panel.py, crash_detect.py, realcost.py), copied
unchanged from tradedesk commit 6afdbaac53 except PROJ in regime_attr_states.py. data -> ../../../refdata/regime (outputs).
Runs as CronJob massive/massive-regime-labels (k8s/massive-regime-labels-cron.yaml), 07:15 ET weekdays, workdir = this directory.
Code changes: desk 22 proposes, massive applies (writer freeze).
