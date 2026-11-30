# AWS Glue → Snowflake: Incremental Orders Pipeline

> **Advanced implementation:** [Enterprise Retail CDC Lakehouse](enterprise/README.md) implements five
> CDC domains, immutable manifests, SCD Type 2 customer history, full event ledger, transactional
> referential integrity, Gold dimensional facts and analytics marts, and optional event-driven orchestration.
> Start there for the complex, multi-domain end-to-end example; this README documents the simpler baseline.

An end-to-end reference implementation for a batch data engineering workload using AWS Glue 5.0,
PySpark, Amazon S3, AWS Step Functions, Secrets Manager, and Snowflake. It includes deployment
infrastructure, transformation code, Snowflake DDL, sample data, quality checks, CI, and a runbook.

## Architecture

```mermaid
flowchart TD
    A[Raw JSONL on S3] --> B[Glue PySpark 5.0]
    O[Step Functions] --> B
    B --> C[Quarantine on S3]
    B --> D[Curated Parquet on S3]
    D --> E[Snowflake external stage]
    E --> F[Session temporary table]
    F --> G[Orders MERGE]
    F --> H[Pipeline audit]
    S[Secrets Manager] --> B
```

The job reads one immutable date partition, normalizes and validates input, quarantines invalid
rows, enforces a reject-rate threshold, and keeps the latest event per order. It writes a unique
Parquet attempt prefix and uses a Snowflake storage integration (no static AWS keys) for COPY.
After row-count reconciliation, a transactional MERGE and audit insert publish the warehouse data.

## Repository layout

| Path | Purpose |
| --- | --- |
| `src/glue_orders_job.py` | Glue Spark ETL, data quality, version ordering, Snowflake load/merge |
| `infrastructure/pipeline.yaml` | CloudFormation: S3, IAM, Glue, Step Functions |
| `snowflake/` | Storage integration, service role, tables, stage, verification SQL |
| `data/` | Two synthetic incremental batches, including duplicates and a reject |
| `scripts/` | Deployment and batch execution helpers |
| `config/secret.example.json` | Secrets Manager connection schema (placeholders only) |
| `tests/` | Unit tests, Snowflake loader mocks, local Spark transform tests |
| `.github/workflows/ci.yml` | Automated tests on Python 3.11 and Java 17 |
| `docs/operations.md` | Troubleshooting, recovery, and production hardening |
| `examples/glue_job.py` | Original S3-to-S3 starter example, retained for reference |

## Prerequisites

- AWS account, AWS CLI configured with deployment permissions, region selected, and Bash.
- Snowflake account with an integration administrator, warehouse/database creation privileges,
  and permission to provision a service user. Cloud resources incur charges.
- OpenSSL to generate a key pair; the Glue job uses Snowflake JWT authentication.
- Glue requires connectivity to Snowflake and the connector package location. Use approved
  egress and frozen Linux Python 3.11 wheels in restricted environments.

## Deployment

### 1. Create service key and secret

Generate an encrypted PKCS#8 RSA key and a public key. Never commit the private key or secret.

```bash
openssl genrsa 2048 | openssl pkcs8 -topk8 -v2 aes-256-cbc -out rsa_key.p8
openssl pkey -in rsa_key.p8 -pubout -out rsa_key.pub
```

Copy `config/secret.example.json` to ignored `secret.json`. Populate account, key PEM text
(including newlines encoded as `\n`), and passphrase securely. Leave the sample object names
unless you also change the SQL. Upload the secret in the same AWS region using the default
AWS-managed Secrets Manager encryption key; customer-managed keys need an additional KMS grant.

```bash
export SECRET_ARN=$(aws secretsmanager create-secret --name glue-orders-snowflake \
  --secret-string file://secret.json --query ARN --output text)
export STACK_NAME=glue-orders-demo
export BUCKET_NAME=your-unique-pipeline-bucket
bash scripts/deploy.sh
```

This creates the encrypted bucket, Glue job, orchestrator and integration role. The Snowflake
role initially denies all assumption. The script uploads the Glue Python artifact afterwards.

### 2. Establish Snowflake's S3 storage integration

In `snowflake/01_storage_integration.sql`, set the `SnowflakeRoleArn` and `Bucket` stack outputs.
Run the SQL as an authorized administrator. `DESC INTEGRATION` returns Snowflake's IAM user
ARN and external ID. Update the same CloudFormation stack with those exact values:

```bash
export SNOWFLAKE_IAM_USER_ARN='arn:aws:iam::...:user/...'
export SNOWFLAKE_EXTERNAL_ID='value-from-desc-integration'
bash scripts/deploy.sh
```

The integration role can then read only `curated/orders/`. Its trust requires the Snowflake
IAM principal and matching external ID. No AWS access key is needed in Snowflake.

### 3. Provision Snowflake objects

Replace the bucket and public-key placeholders in `snowflake/02_warehouse.sql`. Use the
base64 public key content without BEGIN/END headers (not the private key). Run the SQL.
It creates `GLUE_DEMO.INGEST.ORDERS`, `PIPELINE_RUNS`, `ORDERS_STAGE`, `ORDERS_WH`, and a
service user with scoped privileges. If a service user already exists, verify its public key.

### 4. Upload and execute the sample batches

```bash
aws s3 cp data/ "s3://$BUCKET_NAME/raw/orders/" --recursive
bash scripts/run_batch.sh 2026-01-01
# Wait until the Step Functions execution succeeds before starting the next batch.
bash scripts/run_batch.sh 2026-01-02
```

The execution ARN is printed; monitor it in the Step Functions console or via
`aws stepfunctions describe-execution --execution-arn <arn>`.

Alternatively, start the Glue job directly with `--BATCH_DATE` and the same date string.
The job receives bucket, secret ARN, and reject threshold from CloudFormation defaults.

### 5. Verify the result

Run `snowflake/03_validation.sql`. With a fresh target, the expected data is:

| Batch | Raw | Reject | Valid | Staged (unique) | Target orders |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2026-01-01 | 5 | 1 | 4 | 3 | 3 |
| 2026-01-02 | 3 | 0 | 3 | 3 | 4 |

`O-100` ends as SHIPPED; `O-104` is new; `O-103` is rejected for negative amount.
Replaying either batch should not increase the number of target orders or revert newer events.
The audit table records each successful attempt (including replays).

## Data contract

Each `.jsonl` line is a JSON object with `order_id`, `customer_id` (1–64 ASCII letters,
digits, `_` or `-`), nonnegative `amount` (up to 12 integer and 2 fractional digits),
three-letter `currency`, `status` (PLACED, PAID, SHIPPED, CANCELLED), and `updated_at` in
exact UTC format `YYYY-MM-DDTHH:mm:ssZ`. All fields are required. The batch input defaults to
a 25% maximum reject rate; an empty or entirely rejected batch always fails. The output
stores normalized numeric values as strings in Parquet for consistent Snowflake casts.

## Testing

Pure Python contract/loader tests (no cloud credentials needed):

```bash
python -m unittest discover -s tests -v
```

For full local Spark tests use Python 3.11 and Java 17:

```bash
python -m pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
```

Spark tests are skipped when PySpark is not installed. GitHub CI runs them with dependencies.
Cloud integration verification requires deploying into your own AWS and Snowflake accounts.

## Operational design and tradeoffs

- Incremental processing is explicit partition-based ingestion, not a Glue bookmark or CDC stream.
- Same-batch and out-of-order updates are deterministic: latest `updated_at` wins, then SHA-256
  of normalized business fields for equal timestamps. One Glue writer preserves target uniqueness.
- Each retry writes an immutable attempt prefix; no broad overwrite or shared staging table.
- Infrastructure retains the S3 bucket on stack deletion to prevent accidental data loss.
  Delete other stack resources via CloudFormation when done, suspend/drop demo Snowflake objects
  after reviewing dependencies, and use an approved process for retained data and secrets.
- See [the operations runbook](docs/operations.md) for recovery, security, cost and scaling.

## References

- [AWS Glue versions](https://docs.aws.amazon.com/glue/latest/dg/release-notes.html)
- [Glue Python dependencies](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-python-libraries.html)
- [Step Functions Glue integration](https://docs.aws.amazon.com/step-functions/latest/dg/connect-glue.html)
- [Snowflake S3 storage integration](https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration)
- [Snowflake load transformations](https://docs.snowflake.com/en/user-guide/data-load-transform)
