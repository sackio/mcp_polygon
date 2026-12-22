"""Copy quantum-data's sector_etf_iv_daily.parquet (server5-local /mnt/store/zquantum, unreadable from k8s pods) into refdata/ so pods can read it. Atomic; copies only when the source is newer. Source owner: quantum-data (appends weekdays 21:30)."""
import os,shutil,sys
S='/mnt/store/zquantum/qf-data/refdata/sector_etf_iv_daily.parquet';D=('/mnt/server6_nvme_c/massive-refdata' if __import__('os').path.isdir('/mnt/server6_nvme_c/massive-refdata') else '/mnt/nas/data/code/forks/mcp_polygon/data/refdata')+'/sector_etf_iv_daily.parquet'  # live = fast6c (quantum-data e0b22050)
if not os.path.exists(S): sys.exit('source not visible here (%s is server5-local; run on server5, not in a pod)' % S)
if (not os.path.exists(D) or os.path.getmtime(S)>os.path.getmtime(D)):
    shutil.copyfile(S,D+'.part');os.replace(D+'.part',D);print('copied',os.path.getsize(D))
else:print('up to date')
