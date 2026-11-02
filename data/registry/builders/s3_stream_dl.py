import boto3,re,sys,time
from botocore.config import Config
env={}
for l in open('/mnt/nas/data/code/quantum-feed/.env'):
    m=re.match(r'(POLYGON_S3_\w+)=(.*)',l.strip())
    if m: env[m[1]]=m[2].strip('"\'')
d=sys.argv[1]
s=boto3.client('s3',endpoint_url=env['POLYGON_S3_ENDPOINT'],aws_access_key_id=env['POLYGON_S3_ACCESS_KEY'],aws_secret_access_key=env['POLYGON_S3_SECRET_KEY'],config=Config(read_timeout=60,retries={'max_attempts':3}))
b=env['POLYGON_S3_BUCKET'];k=f'us_options_opra/quotes_v1/{d[:4]}/{d[5:7]}/{d}.csv.gz'
n=s.head_object(Bucket=b,Key=k)['ContentLength'];off=0;out=sys.stdout.buffer;tries=0
while off<n:
    try:
        body=s.get_object(Bucket=b,Key=k,Range=f'bytes={off}-')['Body']
        while True:
            c=body.read(4<<20)
            if not c: break
            out.write(c);off+=len(c)
    except BrokenPipeError: sys.exit(1)
    except Exception as e:
        tries+=1
        if tries>40: sys.exit(2)
        sys.stderr.write(f'retry {off}/{n} {e}\n');time.sleep(5)
