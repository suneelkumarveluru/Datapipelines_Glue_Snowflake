"""Glue driver for all five domain CDC feeds; one warehouse transaction per manifest."""
import logging
import sys
import uuid
from .contracts import ENTITIES, manifest_key, parse_manifest, verify_objects, quality_gate, run_prefix
from .spark_transform import read_entity, transform, deduplicate
from .warehouse import connect, load_events

LOG = logging.getLogger(__name__)


def main():
    import boto3
    from awsglue.utils import getResolvedOptions
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from pyspark.context import SparkContext
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    args = getResolvedOptions(sys.argv, ['JOB_NAME', 'BUCKET', 'BATCH_ID', 'SECRET_ARN',
                                        'MAX_REJECT_FRACTION', 'MAX_ORPHANS'])
    bucket, batch, run_id = args['BUCKET'], args['BATCH_ID'], uuid.uuid4().hex
    suffix = run_prefix(batch, run_id)
    threshold, max_orphans = float(args['MAX_REJECT_FRACTION']), int(args['MAX_ORPHANS'])
    if not 0 <= threshold < 1 or max_orphans < 0:
        raise ValueError('Invalid quality configuration')
    s3 = boto3.client('s3')
    manifest = parse_manifest(s3.get_object(Bucket=bucket, Key=manifest_key(batch))['Body'].read(), batch)
    verify_objects(s3, bucket, manifest)
    ctx = GlueContext(SparkContext.getOrCreate())
    spark = ctx.spark_session
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    spark.conf.set('spark.sql.ansi.enabled', 'false')
    spark.conf.set('spark.sql.legacy.timeParserPolicy', 'CORRECTED')
    job = Job(ctx)
    job.init(args['JOB_NAME'], args)
    metrics = {}
    for entity in ENTITIES:
        files = [f for f in manifest.files if f.entity == entity]
        if not files:
            continue
        raw = read_entity(spark, bucket, files, entity)
        annotated = transform(raw, entity).persist(StorageLevel.MEMORY_AND_DISK)
        clean = None
        try:
            actual = {r.source_key: r['count'] for r in annotated.groupBy('source_key').count().collect()}
            expected = {f.key: f.rows for f in files}
            if actual != expected:
                raise ValueError(f'Per-object counts disagree for {entity}: {actual} != {expected}')
            raw_count = sum(actual.values())
            rejected = annotated.filter(F.col('reason') != '')
            reject_count = rejected.count()
            if reject_count:
                rejected.select('raw_json', 'source_key', 'reason').write.mode('errorifexists').json(
                    f's3://{bucket}/quarantine/{suffix}/{entity}/')
            quality_gate(sum(expected.values()), raw_count, reject_count, threshold)
            clean = deduplicate(annotated.filter(F.col('reason') == '')).persist(StorageLevel.MEMORY_AND_DISK)
            staged = clean.count()
            metrics[entity] = {'expected': sum(expected.values()), 'raw': raw_count,
                               'rejected': reject_count, 'staged': staged}
            LOG.info('batch=%s run=%s entity=%s metrics=%s', batch, run_id, entity, metrics[entity])
            clean.write.mode('errorifexists').parquet(f's3://{bucket}/silver/{suffix}/{entity}/')
        finally:
            if clean is not None:
                clean.unpersist()
            annotated.unpersist()
    verify_objects(s3, bucket, manifest)
    connection = connect(args['SECRET_ARN'])
    try:
        result = load_events(connection, manifest, run_id, metrics, max_orphans)
    finally:
        connection.close()
    job.commit()
    LOG.info('Committed batch=%s run=%s warehouse=%s', batch, run_id, result)
