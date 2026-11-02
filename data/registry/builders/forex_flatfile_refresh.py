# Nightly: download uncached global_forex/minute_aggs_v1 daily files into .cache/flatfiles (boto3; creds from quantum-feed .env).
import boto3,re,os,datetime as D
from botocore.config import Config
env={}
for l in open('/mnt/nas/data/code/quantum-feed/.env'):
    m=re.match(r'(POLYGON_S3_\w+)=(.*)',l.strip())
    if m: env[m[1]]=m[2].strip('"\'')
s=boto3.client('s3',endpoint_url=env['POLYGON_S3_ENDPOINT'],aws_access_key_id=env['POLYGON_S3_ACCESS_KEY'],aws_secret_access_key=env['POLYGON_S3_SECRET_KEY'],config=Config(read_timeout=120,retries={'max_attempts':3}))
b=env['POLYGON_S3_BUCKET'];C='/mnt/nas/data/code/forks/mcp_polygon/.cache/flatfiles/'
have=set(os.listdir(C));y=D.date.today().year;got=[];err=[]
for yr in (y-1,y):
    for pg in s.get_paginator('list_objects_v2').paginate(Bucket=b,Prefix=f'global_forex/minute_aggs_v1/{yr}/'):
        for o in pg.get('Contents',[]):
            k=o['Key'];d=k[-17:-7];fn=f'global_forex_minute_aggs_v1_{d[:4]}_{d[5:7]}_{d}.csv.gz'
            if fn in have: continue
            try: s.download_file(b,k,C+fn+'.part');os.replace(C+fn+'.part',C+fn);got.append(d)
            except Exception as e: err.append((d,str(e)[:80]))
print('downloaded',got,'errors',err)
