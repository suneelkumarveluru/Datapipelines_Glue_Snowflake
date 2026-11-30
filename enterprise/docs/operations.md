# Enterprise retail CDC operations and design notes

## Failure triage

| Stage | Signal | Recovery |
| --- | --- | --- |
| Publish | Conditional S3 precondition failure | If same bytes retry safely; otherwise issue a new batch ID |
| Discover | Missing or invalid manifest, ETag mismatch | Inspect producer completion. Do not overwrite existing files; produce a corrected batch |
| Spark | File-count mismatch, entity threshold exceeded | Inspect CloudWatch and quarantine; fix source and publish new manifest |
| Stage COPY | Snowflake role, format or network failure | Check storage integration/role trust, exact attempt prefix and Glue connectivity |
| Warehouse reconciliation | Entity counts differ | Inspect silver attempt and load query history; rerun after fix |
| Referential integrity | DQ orphan count exceeds configured limit | Publish missing related events in a compatible batch or adjust upstream ordering; failed transaction is invisible |
| Commit ambiguity | Connection loss after commit | Replay same manifest; ledger event ID and registry prevent duplicate business data |

Use the Step Functions execution history, Glue logs, and CloudWatch metrics to trace a batch. The job
logs its run UUID and per-entity expected/raw/rejected/staged counts. Quarantine includes the original
payload and reason (contains PII); access only for authorized data stewards. The success audit includes
manifest SHA, event counts and orphan counts; rejected batches are logged by Glue and Step Functions,
not as committed Snowflake runs. SNS carries the batch ID and execution ID, not raw data.

## Recovery and backfill

Replaying a batch creates new Silver and quarantine attempt prefixes. It does not rewrite a previously
committed attempt. The warehouse ledger MERGE only inserts new event IDs. The batch registry blocks
reusing a committed batch ID when manifest content changes. When data is corrected, emit a new event
and manifest; a real source correction needs an appropriate event timestamp/sequence. Late historical
events can change a customer SCD2 interval and as-of fact classification without resetting newer state.
Deleting a product with active order lines fails referential-integrity checks; deleting an order requires
deleting its lines/payments in the same batch (or satisfying the configured orphan policy).

Run one writer for this ledger. Standard Snowflake table unique/primary constraints are metadata only;
multiple independent jobs or ad hoc DML could violate uniqueness. Job concurrency is set to one. A
retry does not depend on stored stage file load metadata because it uses a new path and temporary table.

## Scalability and production decisions

- The history ledger is append-only, and Gold objects are secure **views**, so late events are reflected
  immediately. For high-volume BI, materialize affected-key histories/dimensions and facts in dynamic
  tables or incremental tasks with a tested refresh SLA. Benchmark warehouse credit cost and clustering.
- Spark reads per-object to reconcile exact counts; for millions of files use presigned/authorized
  manifest batches with path-based grouping, optimized file sizes, Spark partitions and distributed
  metadata scans. Tune Glue workers and Snowflake warehouse independently.
- Default strict quality scans the current event ledger for referential integrity. With large datasets,
  validate only affected keys using a control table and scheduled full reconciliation. An orphan allowance
  >0 is a deliberate eventual-consistency decision, never an accidental relaxation.
- Bootstrap integration role initially denies assumption, then scopes trust to the Snowflake-provided
  principal/external ID. Use separate accounts/environments, restricted network paths, KMS encryption,
  resource tagging, retention and key rotation in production.
- Hashing email is pseudonymization, not anonymization. Replace unsalted hashes with governed tokenization
  or keyed HMAC if identity matching is required. Bronze/quarantine retention and deletion policies must
  match privacy obligations. BI exposes non-email customer attributes; restrict access further as needed.
- Real-time ingestion or high-concurrency producers need a durable queue, sequenced dispatch and
  materialized offsets or CDC checkpointing. This model is manifest-based micro-batch CDC, not streaming.
- No currency conversion, partial refund tracking, GDPR erasure implementation or payment reconciliation
  with external bank statements is claimed. Add explicit contracts for those requirements.

## Cleanup and isolation

The sample stack creates its own bucket, job, workflow, IAM roles and SNS topic. The bucket is retained
on stack deletion to prevent accidental loss; Silver expires after 30 days and quarantine after 90 days.
Review dependencies and retention requirements before removing demo Snowflake resources, secret or
retained S3 objects. The separate starter pipeline infrastructure is unaffected.
