# AWS Glue Data Pipeline Examples

A starter AWS Glue PySpark job that loads Parquet data from S3 and appends results partitioned by ingestion date.

## Prerequisites

An AWS Glue runtime with PySpark, an IAM role with appropriate S3 permissions, and an existing source dataset that contains `event_timestamp`.

## Job parameters

```
--JOB_NAME example-etl
--SOURCE_S3 s3://your-source-bucket/input/
--TARGET_S3 s3://your-target-bucket/output/
```

Run `examples/glue_job.py` as an AWS Glue job, not as ordinary local Python. This is an S3-to-S3 ETL foundation; a Snowflake loading step and idempotent retry strategy are future enhancements.
