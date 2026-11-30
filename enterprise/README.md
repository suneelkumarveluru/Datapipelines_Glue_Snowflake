# Enterprise retail CDC lakehouse: AWS Glue → Snowflake

This is the advanced, independently deployable project in this repository. It models an omnichannel
retailer with five upstream domains, immutable CDC ingestion, Spark distributed transformations,
late-arriving data management, a Snowflake event ledger, Type 2 dimensions, facts and secured BI marts.
The simpler orders-only project remains at the repository root.

## Architecture

```mermaid
flowchart TD
    A[Customer, product, order, line and payment feeds] --> B[Immutable S3 Bronze batches]
    B --> C[Manifest commit]
    C --> D[EventBridge or manual trigger]
    D --> E[Step Functions]
    E --> F[Glue 5.0 PySpark job]
    F --> Q[Quarantine with reject codes]
    F --> P[Silver Parquet by entity and attempt]
    P --> X[Snowflake external stage]
    X --> Y[Temporary load and count reconciliation]
    Y --> Z[Transactional CDC ledger and audit]
    Z --> S[Current state and SCD2 history]
    S --> G[Gold dimensions and facts]
    G --> H[Sales, finance and customer marts]
    E --> N[SNS failure notification]
```

## Why this design is more complex than an ordinary ETL

| Concern | Implementation |
| --- | --- |
| Upstream completeness | Producer writes conditional S3 objects then a commit manifest containing expected rows, ETag and size per file |
| Multi-domain ingestion | Versioned contracts for customers, products, orders, order items and payments |
| Data quality | Per-file reconciliation, per-domain quality thresholds, reject reasons, quarantine, money/quantity validation |
| CDC | Full after-images for inserts and updates; key-only tombstones for deletes; deterministic event identity |
| Late arrivals | Append-only event history, event-time + sequence + hash ordering, no rollback of newer current state |
| Idempotency | Within-batch event deduplication, global ledger MERGE by event ID, committed manifest hash registry |
| Transaction boundary | Multi-entity warehouse load, referential-integrity validation, audit and registry committed together |
| Dimensional modeling | Customer SCD2 history, as-of-order customer join, product dimension, line and payment facts |
| Analytics | Daily/category sales, order cash collection and customer lifetime value; currency-separated aggregation |
| Privacy | Emails hashed in Silver; Gold analyst role has no access to raw, quarantine or email hashes |
| Operations | Infrastructure as code, orchestration, optional manifest-trigger, failure notification, retries, replay and audit |

## Source contract

See [data contracts](docs/data-contract.md) for the complete schema, keys, validation and examples.
The producer emits immutable newline-delimited JSON in `bronze/batch_id=<id>/<entity>/<file>.jsonl`.
Only publish `manifest.json` after all source files are ready. The Glue job reads only listed objects.
S3 metadata is checked before and after processing; every file count must match the manifest.

## Deployment (a separate environment)

Run all commands from the repository root. The stack provisions real, billable AWS resources; Snowflake
warehouses also incur credits. You need AWS CLI credentials, Bash, Python 3.11, OpenSSL and Snowflake admin access.

1. Generate a Snowflake service key pair and create an AWS Secrets Manager secret (default AWS-managed key).

   ```bash
   openssl genrsa 2048 | openssl pkcs8 -topk8 -v2 aes-256-cbc -out retail_key.p8
   openssl pkey -in retail_key.p8 -pubout -out retail_key.pub
   # Populate a local ignored secret.json from enterprise/config/secret.example.json.
   export SECRET_ARN=$(aws secretsmanager create-secret --name retail-cdc-snowflake \
      --secret-string file://secret.json --query ARN --output text)
   export STACK_NAME=retail-cdc-demo
   export BUCKET_NAME=your-globally-unique-retail-bucket
   bash enterprise/scripts/deploy.sh
   ```

2. Run `enterprise/snowflake/01_integration.sql` after substituting the stack outputs for the bucket and
   Snowflake read role ARN. Copy `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID` from `DESC INTEGRATION`.

   ```bash
   export SNOWFLAKE_IAM_USER_ARN='arn:aws:iam::...:user/...'
   export SNOWFLAKE_EXTERNAL_ID='value-from-desc-integration'
   bash enterprise/scripts/deploy.sh
   ```

3. Substitute the bucket and RSA **public** key body (without PEM headers) in `02_storage.sql`, then run
   `02_storage.sql`, `03_silver_views.sql`, and `04_gold_marts.sql` in that order. The analyst role cannot
   query the restricted Silver schema. Grant `RETAIL_ANALYST` only to authorized BI users.

4. Install publisher dependencies, upload the first synthetic batch, and invoke the workflow.

   ```bash
   pip install -r enterprise/requirements-publisher.txt
   python enterprise/scripts/publish_batch.py --bucket "$BUCKET_NAME" --batch-id b001 \
      --directory enterprise/sample_data/b001
   bash enterprise/scripts/run_batch.sh b001
   ```

   Wait for the Step Functions execution to succeed. Repeat for `b002` and `b003`; publish each batch only
   after the previous batch has committed because the demo includes dependent records.

5. Inspect `05_reconciliation.sql` and run `06_demo_assertions.sql`. To exercise failure handling, publish
   `invalid_orphan` and run its batch; it should roll back because `MAX_ORPHANS=0`.

### Optional event-driven operation

Once the integration, SQL objects and artifacts are provisioned, run `AUTO_TRIGGER=true bash enterprise/scripts/deploy.sh`.
An EventBridge wildcard rule matches **only** the `manifest.json` object-created event and passes it to
Step Functions, which extracts the batch ID and invokes Glue. Do not also manually trigger the same batch.
The job has one writer and retries concurrency contention. EventBridge delivery can duplicate or reorder
events; producers should publish dependent batches serially. For high-volume independent streams, replace
this trigger with a durable ordered queue and concurrency-aware dispatcher. Subscribe your team to the
SNS failure topic using an approved endpoint; no subscription is automatically created.

## Expected demo results

| Batch | Raw events | Invalid | Exact duplicates | Staged | Behavior |
| --- | ---: | ---: | ---: | ---: | --- |
| b001 | 11 | 0 | 0 | 11 | Initial two customers, products, orders, three lines, two payments |
| b002 | 8 | 1 | 1 | 6 | New order, customer type update, duplicate/reject and order shipment |
| b003 | 6 | 0 | 0 | 6 | Late customer change, product price update, older order update and three tombstones |
| replay b001 | 11 | 0 | 0 | 11 | Zero new ledger events; no change to current state |
| invalid_orphan | 1 | 0 | 0 | 1 | Snowflake quality gate rolls back the transaction |

After the three successful batches, the ledger has 23 distinct events; active orders are O1 and O3,
with four active lines and two payments. O1's older status update cannot undo SHIPPED. Its order-time
customer segment is PARTNER because of the late event, whereas O3's is BUSINESS. Net sales and settled
payments are both USD 89.00. Product list-price changes do not change the source price on existing lines.

## Testing and CI

```bash
export PYTHONPATH=enterprise/src
python -m pip install -r requirements-dev.txt
python -m unittest discover -s enterprise/tests -v
python enterprise/scripts/package_artifacts.py --output build/retail_pipeline.zip
```

GitHub Actions runs tests for CDC contracts, file reconciliation, warehouse transaction/retry behavior,
all five Spark contracts, duplicate rejection, PII minimization and tombstones. The SQL demo assertions
are an explicit cloud integration test; they require a deployed environment and live Snowflake.

## Code map

| Location | Implementation |
| --- | --- |
| `src/retail_pipeline/contracts.py` | Manifest contract, version and path validation |
| `src/retail_pipeline/spark_transform.py` | Spark transformations and deterministic CDC identifiers |
| `src/retail_pipeline/runner.py` | Multi-entity orchestration, metrics, ETL writes |
| `src/retail_pipeline/warehouse.py` | Snowflake load, stage reconciliation, transaction |
| `infrastructure/retail.yaml` | S3, permissions, Glue, state machine, optional EventBridge, SNS |
| `snowflake/` | Integration, storage, Silver, Gold, reconciliation, integration assertions |
| `scripts/` | Artifact packaging, immutable producer, deployment, workflow invocation |
| `sample_data/` | 3 valid batches and a deliberate orphan failure case |
| `tests/` | Unit and Spark transformation tests |
| `docs/` | Complete data contract and operations runbook |

See [operations](docs/operations.md) for design boundaries, recovery, security and production scaling.
