#!/usr/bin/env python3
"""opra_mirror: mirror recent Massive flatfiles for us_options_opra trades_v1 + day_aggs_v1 to /mnt/overflow/massive/opra_mirror, same layout as
/mnt/store/zpolygon (<lane>/YYYY/MM/YYYY-MM-DD.csv.gz), so k8s pods can read them without server5's local store (zpolygon embargo, thread-tradedesk-5 11-09).
Copies any of the last DAYS calendar days' files that are missing or whose size differs from S3 (Massive re-uploads files). Writes .part then renames.
Keeps KEEP days; older mirrored files are deleted (re-creatable from S3). S3 creds: POLYGON_S3_* in this repo's .env, never printed.
Usage: opra_mirror.py [--days 7] [--keep 30]"""
import os,re,sys,datetime as dt,boto3
from botocore.config import Config
G='/mnt/nas/data/code/forks/mcp_polygon/';OUT='/mnt/overflow/massive/opra_mirror/us_options_opra/'
E=open(G+'.env').read();g=lambda k:re.search(rf'^{k}\w*=(\S+)',E,re.M).group(1)
s3=boto3.client('s3',endpoint_url=g('POLYGON_S3_ENDPOINT'),aws_access_key_id=g('POLYGON_S3_ACCESS'),aws_secret_access_key=g('POLYGON_S3_SECRET'),config=Config(signature_version='s3v4'))
B=g('POLYGON_S3_BUCKET');DAYS=int(sys.argv[sys.argv.index('--days')+1]) if '--days' in sys.argv else 7;KEEP=int(sys.argv[sys.argv.index('--keep')+1]) if '--keep' in sys.argv else 30
today=dt.date.today();want={(today-dt.timedelta(days=i)).isoformat() for i in range(DAYS)}
got=skip=0;newest={}
for lane in ('trades_v1','day_aggs_v1'):
    for ym in sorted({d[:7] for d in want}):
        y,m=ym.split('-')
        for o in s3.list_objects_v2(Bucket=B,Prefix=f'us_options_opra/{lane}/{y}/{m}/').get('Contents',[]):
            d=os.path.basename(o['Key'])[:10]
            if d not in want:continue
            p=OUT+o['Key'].split('us_options_opra/',1)[1];newest[lane]=max(newest.get(lane,''),d)
            if os.path.exists(p) and os.path.getsize(p)==o['Size']:skip+=1;continue
            os.makedirs(os.path.dirname(p),exist_ok=True);s3.download_file(B,o['Key'],p+'.part')
            if os.path.getsize(p+'.part')!=o['Size']:sys.exit(f'FAIL size mismatch {o["Key"]}')
            os.replace(p+'.part',p);got+=1
    cut=(today-dt.timedelta(days=KEEP)).isoformat()
    for y in os.listdir(OUT+lane) if os.path.isdir(OUT+lane) else []:
        for m in os.listdir(OUT+lane+'/'+y):
            for f in os.listdir(OUT+lane+'/'+y+'/'+m):
                if f[:10]<cut:os.remove(OUT+lane+'/'+y+'/'+m+'/'+f)
print(f"opra_mirror got {got} skipped {skip} newest {newest}")
