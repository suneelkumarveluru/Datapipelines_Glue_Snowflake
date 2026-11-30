"""Versioned CDC contract shared by publisher, ETL and warehouse loader."""
from dataclasses import dataclass
import datetime as dt
import hashlib
import json
import re

SCHEMA_VERSION = 1
ENTITIES = {
    'customers': {'keys': ('customer_id',), 'fields': {'customer_id': 'id', 'segment': 'segment',
                   'country': 'country', 'email': 'email'}},
    'products': {'keys': ('product_id',), 'fields': {'product_id': 'id', 'product_name': 'text',
                  'category': 'text', 'unit_price': 'money'}},
    'orders': {'keys': ('order_id',), 'fields': {'order_id': 'id', 'customer_id': 'id',
                'status': 'order_status', 'currency': 'currency', 'ordered_at': 'timestamp'}},
    'order_items': {'keys': ('order_id', 'line_id'), 'fields': {'order_id': 'id', 'line_id': 'id',
                    'product_id': 'id', 'quantity': 'quantity', 'unit_price': 'money', 'discount': 'money'}},
    'payments': {'keys': ('payment_id',), 'fields': {'payment_id': 'id', 'order_id': 'id',
                 'status': 'payment_status', 'amount': 'money', 'currency': 'currency', 'method': 'method'}},
}


def validate_batch_id(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', value):
        raise ValueError('batch_id must contain 1-64 ASCII letters, digits, underscores or hyphens')
    return value


def run_prefix(batch_id, run_id):
    validate_batch_id(batch_id)
    if not re.fullmatch(r'[a-f0-9]{32}', run_id):
        raise ValueError('Invalid run ID')
    return f'batch_id={batch_id}/run_id={run_id}'


def manifest_key(batch_id):
    return f'bronze/batch_id={validate_batch_id(batch_id)}/manifest.json'


@dataclass(frozen=True)
class FileSpec:
    entity: str
    key: str
    rows: int
    size: int
    etag: str


@dataclass(frozen=True)
class Manifest:
    batch_id: str
    files: tuple[FileSpec, ...]
    digest: str


def parse_manifest(raw: bytes, expected_batch: str) -> Manifest:
    """Reject unexpected prefixes, duplicate keys, unsupported versions and implausible counts."""
    validate_batch_id(expected_batch)
    if len(raw) > 2_000_000:
        raise ValueError('Manifest exceeds 2 MB')
    doc = json.loads(raw)
    if not isinstance(doc, dict) or doc.get('schema_version') != SCHEMA_VERSION or doc.get('batch_id') != expected_batch:
        raise ValueError('Manifest version or batch ID mismatch')
    entries = doc.get('files')
    if not isinstance(entries, list) or not 1 <= len(entries) <= 1000:
        raise ValueError('Manifest requires 1-1000 files')
    files, seen = [], set()
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError('Invalid file entry')
        entity, key = entry.get('entity'), entry.get('key')
        if entity not in ENTITIES or not isinstance(key, str):
            raise ValueError('Unknown entity or invalid key')
        prefix = f'bronze/batch_id={expected_batch}/{entity}/'
        if not key.startswith(prefix) or not re.fullmatch(r'[A-Za-z0-9_-]+\.jsonl', key[len(prefix):]):
            raise ValueError('File is outside its batch/entity prefix or not JSONL')
        if key in seen:
            raise ValueError('Duplicate manifest file')
        rows, size, etag = entry.get('rows'), entry.get('size'), entry.get('etag')
        if type(rows) is not int or rows <= 0 or type(size) is not int or size <= 0:
            raise ValueError('rows and size must be positive integers')
        if not isinstance(etag, str) or not re.fullmatch(r'"[a-fA-F0-9]{32}(?:-\d+)?"', etag):
            raise ValueError('Invalid ETag')
        files.append(FileSpec(entity, key, rows, size, etag))
        seen.add(key)
    return Manifest(expected_batch, tuple(files), hashlib.sha256(raw).hexdigest())


def verify_objects(s3, bucket, manifest):
    for f in manifest.files:
        head = s3.head_object(Bucket=bucket, Key=f.key)
        if (head['ETag'], head['ContentLength']) != (f.etag, f.size):
            raise ValueError(f'Manifest object changed: {f.key}')


def quality_gate(expected, raw_count, rejected, threshold):
    if not 0 <= threshold < 1:
        raise ValueError('Reject threshold must be in [0,1)')
    if expected != raw_count:
        raise ValueError(f'Manifest row count mismatch: expected={expected}, actual={raw_count}')
    if raw_count == 0 or rejected >= raw_count or rejected / raw_count > threshold:
        raise ValueError(f'Data quality failure: {rejected}/{raw_count} rejected')
