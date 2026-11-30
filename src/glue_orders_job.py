"""AWS Glue 5.0 incremental orders ETL; importable without AWS for local tests."""

import datetime as dt
import json
import logging
import re
import sys
import uuid

LOG = logging.getLogger(__name__)
FIELDS = ('order_id', 'customer_id', 'amount', 'currency', 'status', 'updated_at')


def batch_path(batch_date, run_id):
    if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', batch_date):
        raise ValueError('BATCH_DATE must be YYYY-MM-DD')
    dt.date.fromisoformat(batch_date)
    if not re.fullmatch(r'[0-9a-f]{32}', run_id):
        raise ValueError('Invalid run ID')
    return f'batch_date={batch_date}/run_id={run_id}'


def quality_gate(raw, rejected, max_reject_fraction):
    if not 0 <= max_reject_fraction < 1:
        raise ValueError('MAX_REJECT_FRACTION must be in [0, 1)')
    if raw <= 0 or rejected >= raw:
        raise ValueError('No valid input rows')
    if rejected / raw > max_reject_fraction:
        raise ValueError(f'Reject rate {rejected / raw:.2%} exceeds threshold')


def transform(raw):
    """Parse JSON lines, annotate rejects, normalize values, and hash business data."""
    from pyspark.sql import functions as F, types as T

    schema = T.StructType([T.StructField(k, T.StringType()) for k in FIELDS]
                          + [T.StructField('_corrupt_record', T.StringType())])
    data = raw.withColumn('parsed', F.from_json('value', schema, {
        'mode': 'PERMISSIVE', 'columnNameOfCorruptRecord': '_corrupt_record'
    })).select('value', 'source_file', 'parsed.*')
    data = data.withColumn('amount_text', F.trim('amount'))
    for field in ('order_id', 'customer_id', 'currency', 'status'):
        data = data.withColumn(field, F.trim(F.col(field)))
    for field in ('currency', 'status'):
        data = data.withColumn(field, F.upper(F.col(field)))
    data = data.withColumn('event_ts', F.to_timestamp('updated_at', "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    identifier = r'^[A-Za-z0-9_-]{1,64}$'
    rules = [
        (F.col('_corrupt_record').isNull(), 'INVALID_JSON'),
        (F.col('order_id').rlike(identifier), 'INVALID_ORDER_ID'),
        (F.col('customer_id').rlike(identifier), 'INVALID_CUSTOMER_ID'),
        (F.col('amount_text').rlike(r'^\d{1,12}(\.\d{1,2})?$'), 'INVALID_AMOUNT'),
        (F.col('currency').rlike(r'^[A-Z]{3}$'), 'INVALID_CURRENCY'),
        (F.col('status').isin('PLACED', 'PAID', 'SHIPPED', 'CANCELLED'), 'INVALID_STATUS'),
        (F.col('updated_at').rlike(r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$')
         & F.col('event_ts').isNotNull(), 'INVALID_TIMESTAMP'),
    ]
    data = data.withColumn('reason', F.concat_ws('|', *[
        F.when(~F.coalesce(rule, F.lit(False)), F.lit(reason)) for rule, reason in rules
    ]))
    data = data.withColumn('amount', F.col('amount_text').cast('decimal(14,2)'))
    data = data.withColumn('updated_at', F.date_format('event_ts', "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    return data.withColumn('row_hash', F.sha2(F.to_json(F.struct(*FIELDS)), 256))


def deduplicate(valid):
    from pyspark.sql import functions as F, Window

    window = Window.partitionBy('order_id').orderBy(
        F.desc('updated_at'), F.desc('row_hash'), F.asc('source_file'))
    return (valid.withColumn('_rank', F.row_number().over(window))
            .filter('_rank = 1').select(*FIELDS, 'row_hash', 'source_file'))


def connect_snowflake(secret_arn):
    import boto3
    import snowflake.connector
    from cryptography.hazmat.primitives import serialization

    secret = json.loads(boto3.client('secretsmanager').get_secret_value(
        SecretId=secret_arn)['SecretString'])
    passphrase = secret.get('private_key_passphrase')
    key = serialization.load_pem_private_key(secret['private_key_pem'].encode(),
                                             password=passphrase.encode() if passphrase else None)
    der = key.private_bytes(serialization.Encoding.DER,
                            serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    config = {k: secret[k] for k in ('account', 'user', 'warehouse', 'database', 'schema', 'role')}
    return snowflake.connector.connect(**config, authenticator='SNOWFLAKE_JWT', private_key=der,
                                       login_timeout=60, network_timeout=180, autocommit=True)


MERGE_SQL = """
MERGE INTO ORDERS t USING LOAD_ORDERS_TMP s ON t.ORDER_ID = s.ORDER_ID
WHEN MATCHED AND (s.UPDATED_AT > t.UPDATED_AT OR
    (s.UPDATED_AT = t.UPDATED_AT AND s.ROW_HASH > t.ROW_HASH)) THEN UPDATE SET
    t.CUSTOMER_ID=s.CUSTOMER_ID, t.AMOUNT=s.AMOUNT, t.CURRENCY=s.CURRENCY,
    t.STATUS=s.STATUS, t.UPDATED_AT=s.UPDATED_AT, t.ROW_HASH=s.ROW_HASH,
    t.SOURCE_FILE=s.SOURCE_FILE, t.BATCH_DATE=s.BATCH_DATE, t.LOADED_AT=CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (ORDER_ID,CUSTOMER_ID,AMOUNT,CURRENCY,STATUS,UPDATED_AT,
    ROW_HASH,SOURCE_FILE,BATCH_DATE) VALUES (s.ORDER_ID,s.CUSTOMER_ID,s.AMOUNT,
    s.CURRENCY,s.STATUS,s.UPDATED_AT,s.ROW_HASH,s.SOURCE_FILE,s.BATCH_DATE)
"""


def load_snowflake(connection, batch_date, run_id, counts):
    """Load the immutable attempt prefix and atomically MERGE plus audit."""
    prefix = batch_path(batch_date, run_id)
    cur = connection.cursor()
    try:
        cur.execute('ALTER SESSION SET ERROR_ON_NONDETERMINISTIC_MERGE = TRUE')
        cur.execute('CREATE TEMPORARY TABLE LOAD_ORDERS_TMP LIKE ORDERS')
        # Path is constructed exclusively from validated date and UUID; no arbitrary SQL input.
        cur.execute(f"""
            COPY INTO LOAD_ORDERS_TMP (ORDER_ID,CUSTOMER_ID,AMOUNT,CURRENCY,STATUS,
                UPDATED_AT,ROW_HASH,SOURCE_FILE,BATCH_DATE)
            FROM (SELECT $1:order_id::VARCHAR, $1:customer_id::VARCHAR,
                $1:amount::NUMBER(14,2), $1:currency::VARCHAR, $1:status::VARCHAR,
                TO_TIMESTAMP_NTZ($1:updated_at::VARCHAR,'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
                $1:row_hash::VARCHAR, $1:source_file::VARCHAR, TO_DATE('{batch_date}')
                FROM @ORDERS_STAGE/{prefix}/)
            FILE_FORMAT=(TYPE=PARQUET) PATTERN='.*[.]parquet' ON_ERROR='ABORT_STATEMENT'
        """)
        cur.execute('SELECT COUNT(*), COUNT(DISTINCT ORDER_ID) FROM LOAD_ORDERS_TMP')
        loaded, unique = cur.fetchone()
        if loaded != counts['deduplicated'] or unique != loaded:
            raise RuntimeError(f'Stage reconciliation failed: loaded={loaded}, unique={unique}')
        cur.execute('BEGIN')
        try:
            cur.execute(MERGE_SQL)
            cur.execute('''INSERT INTO PIPELINE_RUNS
                (RUN_ID,BATCH_DATE,RAW_COUNT,REJECT_COUNT,VALID_COUNT,STAGED_COUNT)
                VALUES (%s,%s,%s,%s,%s,%s)''',
                (run_id, batch_date, counts['raw'], counts['rejected'], counts['valid'], loaded))
            cur.execute('COMMIT')
        except Exception:
            cur.execute('ROLLBACK')
            raise
    finally:
        cur.close()


def main():
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext
    from pyspark.sql import functions as F
    from pyspark import StorageLevel

    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    args = getResolvedOptions(sys.argv, ['JOB_NAME', 'BUCKET', 'BATCH_DATE',
                                        'SECRET_ARN', 'MAX_REJECT_FRACTION'])
    date, run_id = args['BATCH_DATE'], uuid.uuid4().hex
    suffix = batch_path(date, run_id)
    fraction = float(args['MAX_REJECT_FRACTION'])
    if not 0 <= fraction < 1:
        raise ValueError('Invalid reject fraction')
    context = GlueContext(SparkContext.getOrCreate())
    spark = context.spark_session
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    spark.conf.set('spark.sql.ansi.enabled', 'false')
    spark.conf.set('spark.sql.legacy.timeParserPolicy', 'CORRECTED')
    job = Job(context)
    job.init(args['JOB_NAME'], args)
    root = f"s3://{args['BUCKET']}"
    source = f'{root}/raw/orders/batch_date={date}/'
    raw = (spark.read.option('pathGlobFilter', '*.jsonl').text(source)
           .withColumn('source_file', F.input_file_name()))
    annotated = transform(raw).persist(StorageLevel.MEMORY_AND_DISK)
    valid = None
    try:
        raw_count = annotated.count()
        rejected = annotated.filter(F.col('reason') != '')
        reject_count = rejected.count()
        if reject_count:
            rejected.select('value', 'source_file', 'reason').write.mode('errorifexists').json(
                f'{root}/quarantine/orders/{suffix}/')
        quality_gate(raw_count, reject_count, fraction)
        valid = deduplicate(annotated.filter(F.col('reason') == '')).persist(StorageLevel.MEMORY_AND_DISK)
        counts = {'raw': raw_count, 'rejected': reject_count, 'valid': raw_count - reject_count,
                  'deduplicated': valid.count()}
        LOG.info('run=%s batch=%s counts=%s', run_id, date, counts)
        # Serialize money canonically to avoid Parquet decimal-reader differences.
        valid.withColumn('amount', F.col('amount').cast('string')).write.mode('errorifexists').parquet(
            f'{root}/curated/orders/{suffix}/')
        connection = connect_snowflake(args['SECRET_ARN'])
        try:
            load_snowflake(connection, date, run_id, counts)
        finally:
            connection.close()
        job.commit()
        LOG.info('Committed run=%s batch=%s', run_id, date)
    finally:
        if valid is not None:
            valid.unpersist()
        annotated.unpersist()


if __name__ == '__main__':
    main()
