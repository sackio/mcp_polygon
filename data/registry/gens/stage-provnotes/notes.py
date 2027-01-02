#!/usr/bin/env python3
"""stage-provnotes: provenance.producer notes waiting for the next registry generation. Call add(datasets) from that stage's patch.py
(before Q.generation), then sign the changed entries with the rest. Idempotent. plan:P20
  ticker_sector_pit_v1  quantum-data 3c254730 item 2 (quantum-reviewer 92544522)
Also due then, if fx_daily_all gets a generation: massive/p212 (text in meta.json traps)."""
NOTES = {
    'ticker_sector_pit_v1': 'A row is visible in replay from the time its inputs were held; live gets it only at the next daily build, so later. '
                            'Month-end rows of snaps after 2026-12-31 are stamped no earlier than cik_ticker_monthend_pit_v1 first held the snap (quantum-reviewer 92544522).',
}


def add(datasets):
    done = []
    for e in datasets:
        t = NOTES.get(e['name'])
        if t and t not in e['provenance']['producer']:
            e['provenance']['producer'] = e['provenance']['producer'].rstrip().rstrip('.') + '. ' + t; done.append(e['name'])
    return done


if __name__ == '__main__':
    import json, sys
    d = json.load(open(sys.argv[1])); print('changed:', add(d['datasets']), 'again:', add(d['datasets']))
    print([e['provenance']['producer'] for e in d['datasets'] if e['name'] in NOTES])
