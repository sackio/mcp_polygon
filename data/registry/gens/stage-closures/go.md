# stage-closures: EDGAR closure days in my SEC builders (massive/p1hu, quantum-data fab0ab6c). plan:P20
No registry entry changes. `closures.diff` adds builders/_edgar_calendar.py (copy of quantum-feed edgar_calendar.py @27478faca) and uses it in
edgar_release (_apis_util), sec_fsds_pit_stamp, sec_exhibit21_pit, mind_qa; tests/test_edgar_release.py gains 5 cases and a check that the copy equals quantum-feed's.
Not changed: congress_ptr_public (its rule is the Senate's and the Clerk's posting days, not EDGAR's).
Rows that move later (none earlier): sec_fsds_pit 1,919 of 23,429,754 (31 filings; new file sha256 dc6f8e745ec2, every other column equal), sec_filing_events_v2 2,
sec_13d_filings 7, sec_13g_filings 8, sec_13d_filings_2004_2012_v1 22, sec_merger_filings_v1 3 and _v2 9, sec_8k_item103_2004_2022_v1 2, sec_8k_item701_2010_2021_v1 15. sec_exhibit21_pit_v1 0.
Go order: git apply; restamp fsds (sec_fsds_pit_stamp.py <copy>) and swap; run the builders of the others, compare (only available_at, only later), swap live and NAS;
sec_13d_filings goes with stage-sec13d (one capture) and moves its SNAP_RESTAMP cut in watchdog.py to that capture.
