"""Spark transformations: schema enforcement, normalization, PII minimization, CDC identity."""
from .contracts import ENTITIES


def read_entity(spark, bucket, files, entity):
    from pyspark.sql import functions as F
    from functools import reduce
    frames = [spark.read.text(f's3://{bucket}/{f.key}').select(
        F.col('value').alias('raw_json'), F.lit(f.key).alias('source_key'))
        for f in files if f.entity == entity]
    if not frames:
        raise ValueError(f'No manifest files for {entity}')
    return reduce(lambda l, r: l.unionByName(r), frames)


def transform(raw, entity):
    from pyspark.sql import functions as F, types as T
    conf = ENTITIES[entity]
    fields = conf['fields']
    record = T.StructType([T.StructField(k, T.StringType()) for k in fields])
    envelope = T.StructType([T.StructField('event_time', T.StringType()),
                             T.StructField('sequence', T.StringType()),
                             T.StructField('operation', T.StringType()),
                             T.StructField('record', record),
                             T.StructField('_corrupt_record', T.StringType())])
    frame = raw.withColumn('parsed', F.from_json('raw_json', envelope, {
        'mode': 'PERMISSIVE', 'columnNameOfCorruptRecord': '_corrupt_record'
    })).select('raw_json', 'source_key', 'parsed.*')
    frame = frame.withColumn('operation', F.upper(F.trim('operation')))
    frame = frame.withColumn('parsed_time', F.to_timestamp('event_time', "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    time_re = r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$'
    rules = [('INVALID_JSON', F.col('_corrupt_record').isNull() & F.col('record').isNotNull()),
             ('INVALID_OPERATION', F.col('operation').isin('I', 'U', 'D')),
             ('INVALID_SEQUENCE', F.col('sequence').rlike(r'^\d{1,18}$')),
             ('INVALID_EVENT_TIME', F.col('event_time').rlike(time_re) & F.col('parsed_time').isNotNull())]
    normalized = []
    for name, kind in fields.items():
        value = F.trim(F.col(f'record.{name}'))
        label = name
        if kind == 'id':
            predicate = value.rlike(r'^[A-Za-z0-9_-]{1,64}$')
        elif kind == 'money':
            predicate = value.rlike(r'^\d{1,12}(\.\d{1,2})?$')
            value = value.cast('decimal(14,2)').cast('string')
        elif kind == 'quantity':
            predicate = value.rlike(r'^[1-9][0-9]{0,6}$')
            value = value.cast('int').cast('string')
        elif kind == 'email':
            predicate = value.rlike(r'^[^\s@]+@[^\s@]+\.[^\s@]+$') & (F.length(value) <= 254)
            value = F.sha2(F.lower(value), 256)
            label = 'email_sha256'
        elif kind == 'timestamp':
            predicate = value.rlike(time_re) & F.to_timestamp(value, "yyyy-MM-dd'T'HH:mm:ss'Z'").isNotNull()
        elif kind == 'country':
            value = F.upper(value)
            predicate = value.rlike(r'^[A-Z]{2}$')
        elif kind == 'currency':
            value = F.upper(value)
            predicate = value.rlike(r'^[A-Z]{3}$')
        elif kind == 'segment':
            value = F.upper(value)
            predicate = value.isin('CONSUMER', 'BUSINESS', 'PARTNER')
        elif kind == 'order_status':
            value = F.upper(value)
            predicate = value.isin('PLACED', 'PAID', 'SHIPPED', 'CANCELLED')
        elif kind == 'payment_status':
            value = F.upper(value)
            predicate = value.isin('PENDING', 'SETTLED', 'REFUNDED', 'FAILED')
        elif kind == 'method':
            value = F.upper(value)
            predicate = value.isin('CARD', 'BANK', 'WALLET', 'CASH')
        else:
            predicate = (F.length(value) >= 1) & (F.length(value) <= 200)
        if name not in conf['keys']:
            predicate = (F.col('operation') == 'D') | predicate
            value = F.when(F.col('operation') != 'D', value)
        rules.append((f'INVALID_{name.upper()}', predicate))
        normalized.append(value.alias(label))
    if entity == 'order_items':
        rules.append(('DISCOUNT_EXCEEDS_GROSS', (F.col('operation') == 'D') |
                      (F.col('record.discount').cast('decimal(14,2)') <=
                       F.col('record.unit_price').cast('decimal(14,2)') * F.col('record.quantity').cast('int'))))
    frame = frame.withColumn('reason', F.concat_ws('|', *[
        F.when(~F.coalesce(predicate, F.lit(False)), F.lit(code)) for code, predicate in rules]))
    frame = frame.withColumn('entity', F.lit(entity))
    frame = frame.withColumn('business_key', F.concat_ws(':', *[F.trim(F.col(f'record.{k}')) for k in conf['keys']]))
    frame = frame.withColumn('sequence', F.col('sequence').cast('long').cast('string'))
    frame = frame.withColumn('payload_json', F.to_json(F.struct(*normalized)))
    return frame.withColumn('event_id', F.sha2(F.to_json(F.struct(
        'entity', 'business_key', 'event_time', 'sequence', 'operation', 'payload_json')), 256))


def deduplicate(frame):
    from pyspark.sql import functions as F, Window
    w = Window.partitionBy('event_id').orderBy('source_key')
    return (frame.withColumn('n', F.row_number().over(w)).filter('n = 1')
            .select('event_id', 'entity', 'business_key', 'event_time', 'sequence',
                    'operation', 'payload_json', 'source_key'))
