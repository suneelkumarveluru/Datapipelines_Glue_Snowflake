# Operations runbook

## Batch contract

Publish immutable newline-delimited JSON files under `raw/orders/batch_date=YYYY-MM-DD/`.
Each run reads exactly one complete batch partition, not a time watermark. Start only after
all producers have finished uploading; do not mutate a published batch. A late update may
arrive in a later batch: the merge uses the source event timestamp, not the batch date.

## Monitoring and investigation

1. Inspect the Step Functions execution and Glue job run status. A failed Glue job fails the workflow.
2. In Glue CloudWatch logs, search `run=` for batch UUID, read/rejected/valid/staged metrics.
3. Review `quarantine/orders/batch_date=.../run_id=.../` for rejected lines and reason codes.
   The quarantine contains original payloads; restrict access and configure retention appropriately.
4. Run `snowflake/03_validation.sql` as an authorized analyst/admin. Reconcile raw = valid + reject,
   and staged <= valid (the difference is within-batch deduplication).
5. For an IAM/stage failure, check `DESC INTEGRATION ORDERS_S3_INT`, the role trust policy,
   S3 prefix grants and `LIST @GLUE_DEMO.INGEST.ORDERS_STAGE` as an authorized role.

## Recovery

Fix infrastructure/credentials or upstream data, then rerun the same batch. The curated
and quarantine paths contain a new UUID so partial outputs never overwrite another attempt.
Any partial warehouse COPY remains confined to a temporary table. The final target merge
and success audit are one transaction. If the worker loses its connection after COMMIT,
another run does not apply an unchanged order twice. Audit rows represent attempts, not
unique batches. The source hash breaks ties deterministically when timestamps match.

Do not manually delete rows to replay a batch. Deliberate business corrections must use a
newer source timestamp. For deletes, add an explicit tombstone contract; this example does
not infer deletes from missing rows. Run exactly one writer to ORDERS (the Glue job has a
concurrency limit of one). Snowflake standard-table primary keys are informational, not
enforced; multiple independent writers require a stronger concurrency design.

## Hardening before production

- Build pinned Linux Python 3.11 wheel bundles; configure Glue's dependency parameter to use them,
  rather than installing from PyPI at runtime. Use private networking and approved egress.
- Add alarms for Glue failures, excess rejects, missing batches, runtime and warehouse credits;
  send notifications to the team's incident channel. Add an orchestrator schedule only after
  confirming the upstream completion SLA and timezone.
- Use customer-managed encryption where required (and add scoped KMS grants), secret rotation,
  Snowflake network policies, separate environments and row-access/masking policies as appropriate.
- Review bucket lifecycle retention, quarantine privacy, Snowflake Time Travel, and recovery targets.
- For very large batches, tune partition counts/file sizes, worker sizing and warehouse size;
  Spark count and window operations incur scans and shuffle. Test production-scale data.
