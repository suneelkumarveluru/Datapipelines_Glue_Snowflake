"""AWS Glue job for Parquet -> partitioned Parquet in S3.

Required Glue job arguments: --JOB_NAME, --SOURCE_S3, --TARGET_S3.
Use IAM roles rather than hardcoded AWS keys.
"""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql.functions import current_timestamp, to_date

args = getResolvedOptions(
    sys.argv, ["JOB_NAME", "SOURCE_S3", "TARGET_S3"]
)
context = GlueContext(SparkContext.getOrCreate())
spark = context.spark_session
job = Job(context)
job.init(args["JOB_NAME"], args)

frame = spark.read.parquet(args["SOURCE_S3"])
if "event_timestamp" not in frame.columns:
    raise ValueError("Input must contain event_timestamp")
result = frame.withColumn(
    "ingest_date", to_date(current_timestamp())
)
result.write.mode("append").partitionBy("ingest_date").parquet(
    args["TARGET_S3"]
)
job.commit()
