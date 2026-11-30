-- Run as ACCOUNTADMIN (or a dedicated integration administrator).
-- Replace BOTH placeholders using CloudFormation outputs before running.
USE ROLE ACCOUNTADMIN;
CREATE STORAGE INTEGRATION IF NOT EXISTS ORDERS_S3_INT
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = '<snowflake-read-role-arn>'
  STORAGE_ALLOWED_LOCATIONS = ('s3://<pipeline-bucket>/curated/orders/');
DESC INTEGRATION ORDERS_S3_INT;
-- Supply STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID to CloudFormation.
