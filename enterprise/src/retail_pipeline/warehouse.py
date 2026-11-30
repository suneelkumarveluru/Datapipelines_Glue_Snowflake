"""Warehouse writer: immutable CDC event ledger and atomic quality gate."""
import json
from .contracts import run_prefix


def connect(secret_arn):
    import boto3
    import snowflake.connector
    from cryptography.hazmat.primitives import serialization
    config = json.loads(boto3.client('secretsmanager').get_secret_value(SecretId=secret_arn)['SecretString'])
    pw = config.get('private_key_passphrase')
    private_key = serialization.load_pem_private_key(config['private_key_pem'].encode(),
                                                       password=pw.encode() if pw else None)
    der = private_key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8,
                                    serialization.NoEncryption())
    values = {k: config[k] for k in ('account', 'user', 'warehouse', 'database', 'schema', 'role')}
    return snowflake.connector.connect(**values, authenticator='SNOWFLAKE_JWT', private_key=der,
                                        login_timeout=60, network_timeout=180, autocommit=True)


def load_events(connection, manifest, run_id, metrics, max_orphans=0):
    prefix = run_prefix(manifest.batch_id, run_id)
    if type(max_orphans) is not int or max_orphans < 0:
        raise ValueError('MAX_ORPHANS must be a nonnegative integer')
    expected = {entity: m['staged'] for entity, m in metrics.items()}
    cursor = connection.cursor()
    try:
        cursor.execute('ALTER SESSION SET ERROR_ON_NONDETERMINISTIC_MERGE=TRUE')
        cursor.execute('''CREATE TEMP TABLE CDC_STAGE_TMP (
          EVENT_ID VARCHAR,ENTITY VARCHAR,BUSINESS_KEY VARCHAR,EVENT_TIME TIMESTAMP_NTZ,
          SOURCE_SEQUENCE NUMBER(18,0),OPERATION VARCHAR,PAYLOAD_JSON VARCHAR,SOURCE_KEY VARCHAR,
          BATCH_ID VARCHAR,RUN_ID VARCHAR)''')
        cursor.execute(f'''COPY INTO CDC_STAGE_TMP
            (EVENT_ID,ENTITY,BUSINESS_KEY,EVENT_TIME,SOURCE_SEQUENCE,OPERATION,PAYLOAD_JSON,SOURCE_KEY,BATCH_ID,RUN_ID)
            FROM (SELECT $1:event_id::VARCHAR,$1:entity::VARCHAR,$1:business_key::VARCHAR,
               TO_TIMESTAMP_NTZ($1:event_time::VARCHAR,'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
               $1:sequence::NUMBER(18,0),$1:operation::VARCHAR,$1:payload_json::VARCHAR,
               $1:source_key::VARCHAR,'{manifest.batch_id}','{run_id}' FROM @SILVER_STAGE/{prefix}/)
            FILE_FORMAT=(TYPE=PARQUET) PATTERN='.*[.]parquet' ON_ERROR='ABORT_STATEMENT' ''')
        cursor.execute('SELECT ENTITY,COUNT(*),COUNT(DISTINCT EVENT_ID) FROM CDC_STAGE_TMP GROUP BY ENTITY')
        actual = {}
        for entity, loaded, unique in cursor.fetchall():
            if loaded != unique:
                raise RuntimeError(f'Duplicated event ID in temporary stage: {entity}')
            actual[entity] = loaded
        if actual != expected:
            raise RuntimeError(f'Warehouse reconciliation mismatch: {actual} != {expected}')
        cursor.execute('BEGIN')
        try:
            cursor.execute('SELECT COUNT(*) FROM BATCH_REGISTRY WHERE BATCH_ID=%s AND MANIFEST_HASH<>%s',
                           (manifest.batch_id, manifest.digest))
            if cursor.fetchone()[0]:
                raise RuntimeError('A committed batch ID cannot be reused with a changed manifest')
            cursor.execute('''MERGE INTO CDC_EVENTS t USING CDC_STAGE_TMP s ON t.EVENT_ID=s.EVENT_ID
              WHEN NOT MATCHED THEN INSERT (EVENT_ID,ENTITY,BUSINESS_KEY,EVENT_TIME,SOURCE_SEQUENCE,OPERATION,
                PAYLOAD,SOURCE_KEY,BATCH_ID,RUN_ID) VALUES (s.EVENT_ID,s.ENTITY,s.BUSINESS_KEY,s.EVENT_TIME,
                s.SOURCE_SEQUENCE,s.OPERATION,PARSE_JSON(s.PAYLOAD_JSON),s.SOURCE_KEY,s.BATCH_ID,s.RUN_ID)''')
            inserted = cursor.rowcount
            cursor.execute('SELECT COUNT(*) FROM DQ_ORPHANS')
            orphan_count = cursor.fetchone()[0]
            if orphan_count > max_orphans:
                raise RuntimeError(f'Referential integrity failed: {orphan_count} active orphan relationships')
            cursor.execute('''MERGE INTO BATCH_REGISTRY t USING (SELECT %s BATCH_ID,%s MANIFEST_HASH) s
              ON t.BATCH_ID=s.BATCH_ID WHEN NOT MATCHED THEN INSERT (BATCH_ID,MANIFEST_HASH)
              VALUES (s.BATCH_ID,s.MANIFEST_HASH)''', (manifest.batch_id, manifest.digest))
            cursor.execute('''INSERT INTO RETAIL_RUNS (RUN_ID,BATCH_ID,MANIFEST_HASH,STAGED_EVENTS,INSERTED_EVENTS,ORPHANS)
              VALUES (%s,%s,%s,%s,%s,%s)''', (run_id, manifest.batch_id, manifest.digest,
                                              sum(expected.values()), inserted, orphan_count))
            for entity, m in sorted(metrics.items()):
                cursor.execute('''INSERT INTO RETAIL_ENTITY_METRICS
                 (RUN_ID,ENTITY,EXPECTED_ROWS,RAW_ROWS,REJECTED_ROWS,STAGED_ROWS)
                 VALUES (%s,%s,%s,%s,%s,%s)''', (run_id, entity, m['expected'], m['raw'], m['rejected'], m['staged']))
            cursor.execute('COMMIT')
            return {'inserted': inserted, 'orphans': orphan_count}
        except Exception:
            cursor.execute('ROLLBACK')
            raise
    finally:
        cursor.close()
