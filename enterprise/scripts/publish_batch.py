"""Publish an immutable local batch: conditional S3 objects first, manifest last."""
import argparse
import hashlib
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from retail_pipeline.contracts import ENTITIES, manifest_key, parse_manifest, validate_batch_id


def put_immutable(s3, bucket, key, data, content_type):
    from botocore.exceptions import ClientError
    digest = hashlib.sha256(data).hexdigest()
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=data, ContentType=content_type,
                      IfNoneMatch='*', Metadata={'sha256': digest})
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('PreconditionFailed', '412'):
            raise
        head = s3.head_object(Bucket=bucket, Key=key)
        if head.get('Metadata', {}).get('sha256') != digest or head['ContentLength'] != len(data):
            raise ValueError(f'Immutable object already exists with different data: {key}') from exc
    head = s3.head_object(Bucket=bucket, Key=key)
    return {'etag': head['ETag'], 'size': head['ContentLength']}


def publish(s3, bucket, batch_id, directory):
    validate_batch_id(batch_id)
    directory = Path(directory)
    if not directory.is_dir():
        raise ValueError('Batch directory does not exist')
    files = []
    for path in sorted(directory.glob('*/*.jsonl')):
        entity = path.parent.name
        if entity not in ENTITIES:
            raise ValueError(f'Unknown entity directory: {entity}')
        data = path.read_bytes()
        if not data or len(data) > 50_000_000:
            raise ValueError(f'File must be 1–50 MB or smaller: {path.name}')
        key = f'bronze/batch_id={batch_id}/{entity}/{path.name}'
        spec = {'entity': entity, 'key': key, 'rows': len(data.splitlines())}
        # Validate names before making writes; placeholder metadata is structurally valid.
        parse_manifest(json.dumps({'schema_version': 1, 'batch_id': batch_id,
            'files': [{**spec, 'etag': '"'+'0'*32+'"', 'size': len(data)}]}).encode(), batch_id)
        spec.update(put_immutable(s3, bucket, key, data, 'application/x-ndjson'))
        files.append(spec)
    manifest = json.dumps({'schema_version': 1, 'batch_id': batch_id, 'files': files},
                          sort_keys=True, separators=(',', ':')).encode()
    parse_manifest(manifest, batch_id)
    put_immutable(s3, bucket, manifest_key(batch_id), manifest, 'application/json')
    return hashlib.sha256(manifest).hexdigest()


def main():
    import boto3
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bucket', required=True)
    parser.add_argument('--batch-id', required=True)
    parser.add_argument('--directory', required=True)
    args = parser.parse_args()
    digest = publish(boto3.client('s3'), args.bucket, args.batch_id, args.directory)
    print(f'Published {args.batch_id} (manifest SHA256: {digest})')


if __name__ == '__main__':
    main()
