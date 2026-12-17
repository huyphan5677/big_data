"""Đồng bộ giữa kho S3 (SeaweedFS) và đĩa tạm của pod.

Code ETL dùng pathlib trên đĩa cục bộ. Thay vì sửa khoảng 70 chỗ, mỗi bước: pull -> chạy -> push.
    python -m aiswatch.storage pull data/app/ web/
    python -m aiswatch.storage push data/app/
    python -m aiswatch.storage rm data/tmp/2026-03-31.zip
    python -m aiswatch.storage watch 60 data/app/ data/predict_all.parquet web/
"""
import os, sys, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

ROOT = Path(os.environ.get('AISWATCH_DATA', '/data')).resolve()
BUCKET = os.environ.get('S3_BUCKET', 'aiswatch-live')


def client():
    return boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT'],
                        aws_access_key_id=os.environ['S3_ACCESS_KEY'], aws_secret_access_key=os.environ['S3_SECRET_KEY'],
                        region_name='us-east-1',
                        config=Config(s3={'addressing_style': 'path'}, retries={'max_attempts': 5, 'mode': 'standard'},
                                      request_checksum_calculation='when_required', response_checksum_validation='when_required'))


def ensure_bucket():
    s3 = client()
    try:
        s3.head_bucket(Bucket=BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=BUCKET)


def objects(prefix, s3=None):
    s3 = s3 or client()
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=BUCKET, Prefix=prefix):
        yield from page.get('Contents', [])


def exists(key):
    return any(o['Key'] == key for o in objects(key))


def _pull_one(s3, o):
    path = ROOT/o['Key']
    stamp = o['LastModified'].timestamp()
    if path.exists() and path.stat().st_size == o['Size'] and path.stat().st_mtime >= stamp:
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f'.{path.name}.{os.getpid()}.part')
    s3.download_file(BUCKET, o['Key'], str(tmp))
    os.utime(tmp, (stamp, stamp))
    tmp.replace(path)
    return 1


def pull(*prefixes):
    s3 = client()
    items = [o for p in prefixes for o in objects(p, s3) if not o['Key'].endswith('/')]
    with ThreadPoolExecutor(8) as pool:
        return sum(pool.map(lambda o: _pull_one(s3, o), items))


def _local(prefix):
    path = ROOT/prefix
    if path.is_file():
        return [path]
    return [p for p in path.rglob('*') if p.is_file() and not p.name.endswith(('.crc', '.part'))] if path.exists() else []


def push(*prefixes):
    s3 = client()
    remote = {o['Key']: o for p in prefixes for o in objects(p, s3)}

    def one(path):
        key = path.relative_to(ROOT).as_posix()
        old = remote.get(key)
        if old and old['Size'] == path.stat().st_size and old['LastModified'].timestamp() >= path.stat().st_mtime:
            return 0
        s3.upload_file(str(path), BUCKET, key)
        return 1
    files = [f for p in prefixes for f in _local(p)]
    with ThreadPoolExecutor(8) as pool:
        return sum(pool.map(one, files))


def rm(*prefixes):
    s3 = client()
    n = 0
    for p in prefixes:
        keys = [{'Key': o['Key']} for o in objects(p, s3)]
        for i in range(0, len(keys), 1000):
            s3.delete_objects(Bucket=BUCKET, Delete={'Objects': keys[i:i+1000]})
            n += len(keys[i:i+1000])
    return n


def main():
    cmd, *args = sys.argv[1:]
    if cmd == 'init':
        ensure_bucket()
        print('bucket sẵn sàng:', BUCKET)
    elif cmd == 'pull':
        print('đã tải', pull(*args), 'file')
    elif cmd == 'push':
        print('đã đẩy', push(*args), 'file')
    elif cmd == 'rm':
        print('đã xoá', rm(*args), 'file')
    elif cmd == 'watch':
        every, *prefixes = args
        while True:
            try:
                n = pull(*prefixes)
                if n: print('đồng bộ', n, 'file', flush=True)
            except Exception as exc:
                print('lỗi đồng bộ:', type(exc).__name__, exc, flush=True)
            time.sleep(int(every))
    else:
        raise SystemExit(__doc__)


if __name__ == '__main__':
    main()
