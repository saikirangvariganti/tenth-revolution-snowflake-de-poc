-- Snowpipe auto-ingest setup: S3 → Snowflake RAW layer
-- Creates external stage, file format, raw table, and pipe

-- Step 1: Create storage integration (run as ACCOUNTADMIN)
CREATE STORAGE INTEGRATION IF NOT EXISTS s3_raw_integration
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<ACCOUNT_ID>:role/snowflake-s3-role'
  STORAGE_ALLOWED_LOCATIONS = ('s3://de-poc-raw-bucket/orders/', 's3://de-poc-raw-bucket/customers/');

-- Step 2: Create JSON file format
CREATE OR REPLACE FILE FORMAT raw.json_format
  TYPE = 'JSON'
  STRIP_OUTER_ARRAY = TRUE
  COMPRESSION = 'AUTO';

-- Step 3: External stage pointing to S3 bucket
CREATE OR REPLACE STAGE raw.s3_orders_stage
  STORAGE_INTEGRATION = s3_raw_integration
  URL = 's3://de-poc-raw-bucket/orders/'
  FILE_FORMAT = raw.json_format;

-- Step 4: Raw landing table (VARIANT column for schema-on-read)
CREATE TABLE IF NOT EXISTS raw.orders_raw (
  src          VARIANT,
  _load_timestamp TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
  _filename    STRING          DEFAULT METADATA$FILENAME
);

-- Step 5: Snowpipe for auto-ingest (triggered by SQS notification)
CREATE OR REPLACE PIPE raw.orders_pipe
  AUTO_INGEST = TRUE
  COMMENT = 'Auto-ingest orders JSON from S3 via SQS event notification'
AS
  COPY INTO raw.orders_raw (src, _filename)
  FROM (
    SELECT $1, METADATA$FILENAME
    FROM @raw.s3_orders_stage
  )
  FILE_FORMAT = raw.json_format;

-- Retrieve SQS ARN for S3 notification configuration
SHOW PIPES LIKE 'orders_pipe';
-- Copy notification_channel from output → configure in S3 bucket event notifications

-- Step 6: Monitor pipe status
SELECT
  SYSTEM$PIPE_STATUS('raw.orders_pipe') AS pipe_status;

-- Step 7: Check ingestion history (last 1 hour)
SELECT *
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
  TABLE_NAME    => 'raw.orders_raw',
  START_TIME    => DATEADD('hour', -1, CURRENT_TIMESTAMP())
));
