USE ROLE ACCOUNTADMIN;
ALTER ACCOUNT SET TIMEZONE = 'Pacific/Auckland';

--------------------------------------------------------------------------
-- Storage Integrations
--------------------------------------------------------------------------
USE ROLE ACCOUNTADMIN;
CREATE STORAGE INTEGRATION citi_bike_storage_integration
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'AZURE'
  ENABLED = TRUE
  AZURE_TENANT_ID = 'a51288de-b781-43b3-9666-50b41f408a2b'
  STORAGE_ALLOWED_LOCATIONS = ('azure://citibike4clay.blob.core.windows.net/citi-bike/');

--------------------------------------------------------------------------
-- IMPORTANT!!!
-- Perform the following steps manually
--------------------------------------------------------------------------

DESC STORAGE INTEGRATION citi_bike_storage_integration;

-- 1. Two important information here:
-- AZURE_CONSENT_URL
-- AZURE_MULTI_TENANT_APP_NAME

-- 2. Navigate to the AZURE_CONSENT_URL in a browser and click Accept to create the Snowflake service principal in your tenant.

-- 3. In the Azure portal, navigate to your Storage Account > Access Control (IAM) > Add role assignment.
-- Assign "Storage Blob Data Reader" for read-only access (loading data)
-- Search for the first characters in AZURE_MULTI_TENANT_APP_NAME noted earlier to find the correct service principal.

--------------------------------------------------------------------------
-- End of manual process. 
--------------------------------------------------------------------------


-- Roles
-- ROLE_INGESTION	Used for ingestion tools to ingest data into Snowflake Raw database only.
-- DEV_ROLE_TRANSFORMATION	Used by dbt for data transformation across Snowflake DEV databases.
-- TEST_ROLE_TRANSFORMATION	Used by dbt for data transformation across Snowflake TEST databases.
-- PROD_ROLE_TRANSFORMATION	Used by dbt for data transformation across Snowflake PROD databases.
-- PROD_ROLE_REPORT	Used by Power BI for querying Snowflake PROD DW database only.
--------------------------------------------------------------------------
USE ROLE SECURITYADMIN;
CREATE OR REPLACE ROLE ROLE_INGESTION;
GRANT ROLE ROLE_INGESTION TO ROLE SYSADMIN;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE ROLE_INGESTION;

USE ROLE ACCOUNTADMIN;
GRANT CREATE DATABASE ON ACCOUNT TO ROLE ROLE_INGESTION;

USE ROLE SECURITYADMIN;
CREATE OR REPLACE ROLE DEV_ROLE_TRANSFORMATION;
GRANT ROLE DEV_ROLE_TRANSFORMATION TO ROLE SYSADMIN;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE DEV_ROLE_TRANSFORMATION;

USE ROLE ACCOUNTADMIN;
GRANT CREATE DATABASE ON ACCOUNT TO ROLE DEV_ROLE_TRANSFORMATION;

USE ROLE SECURITYADMIN;
CREATE OR REPLACE ROLE TEST_ROLE_TRANSFORMATION;
GRANT ROLE TEST_ROLE_TRANSFORMATION TO ROLE SYSADMIN;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE TEST_ROLE_TRANSFORMATION;

USE ROLE ACCOUNTADMIN;
GRANT CREATE DATABASE ON ACCOUNT TO ROLE TEST_ROLE_TRANSFORMATION;

USE ROLE SECURITYADMIN;
CREATE OR REPLACE ROLE PROD_ROLE_TRANSFORMATION;
GRANT ROLE PROD_ROLE_TRANSFORMATION TO ROLE SYSADMIN;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE PROD_ROLE_TRANSFORMATION;

USE ROLE ACCOUNTADMIN;
GRANT CREATE DATABASE ON ACCOUNT TO ROLE PROD_ROLE_TRANSFORMATION;

USE ROLE SECURITYADMIN;
CREATE OR REPLACE ROLE PROD_ROLE_REPORT;
GRANT ROLE PROD_ROLE_REPORT TO ROLE SYSADMIN;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE PROD_ROLE_REPORT;

--------------------------------------------------------------------------
-- Databases
--------------------------------------------------------------------------
USE ROLE ROLE_INGESTION;
CREATE OR REPLACE DATABASE RAW;
CREATE OR REPLACE SCHEMA CITI_BIKE;

GRANT USAGE ON DATABASE RAW TO ROLE DEV_ROLE_TRANSFORMATION;
GRANT USAGE ON SCHEMA RAW.CITI_BIKE TO ROLE DEV_ROLE_TRANSFORMATION;
GRANT SELECT ON ALL TABLES IN SCHEMA RAW.CITI_BIKE TO ROLE DEV_ROLE_TRANSFORMATION;

GRANT USAGE ON DATABASE RAW TO ROLE TEST_ROLE_TRANSFORMATION;
GRANT USAGE ON SCHEMA RAW.CITI_BIKE TO ROLE TEST_ROLE_TRANSFORMATION;
GRANT SELECT ON ALL TABLES IN SCHEMA RAW.CITI_BIKE TO ROLE TEST_ROLE_TRANSFORMATION;

GRANT USAGE ON DATABASE RAW TO ROLE PROD_ROLE_TRANSFORMATION;
GRANT USAGE ON SCHEMA RAW.CITI_BIKE TO ROLE PROD_ROLE_TRANSFORMATION;
GRANT SELECT ON ALL TABLES IN SCHEMA RAW.CITI_BIKE TO ROLE PROD_ROLE_TRANSFORMATION;

-- dbt needs this grant to create schemas in the database.
GRANT CREATE SCHEMA ON DATABASE RAW TO ROLE DEV_ROLE_TRANSFORMATION;

USE ROLE SYSADMIN;

CREATE OR REPLACE DATABASE DP_CITI_BIKE;

-- dbt needs this grant to create schemas in the database.
GRANT CREATE SCHEMA ON DATABASE DP_CITI_BIKE TO ROLE DEV_ROLE_TRANSFORMATION;
GRANT CREATE SCHEMA ON DATABASE DP_CITI_BIKE TO ROLE TEST_ROLE_TRANSFORMATION;
GRANT CREATE SCHEMA ON DATABASE DP_CITI_BIKE TO ROLE PROD_ROLE_TRANSFORMATION;

--------------------------------------------------------------------------
-- Create RAW Tables
--------------------------------------------------------------------------

USE ROLE ROLE_INGESTION;

-- This table has ENABLE_SCHEMA_EVOLUTION. 
-- The column names will be added automatically based on the source files.
CREATE OR REPLACE TABLE RAW.CITI_BIKE.TRIPS 
ENABLE_SCHEMA_EVOLUTION = TRUE (
    BIKEID STRING,
    STARTTIME TIMESTAMP,
    STOPTIME TIMESTAMP,
    TRIPDURATION NUMBER,
    USERTYPE STRING,
    GENDER STRING,
    "BIRTH YEAR" NUMBER,
    "START STATION ID" STRING,
    "END STATION ID" STRING,
    "START STATION NAME" STRING,
    "END STATION NAME" STRING,
    "START STATION LATITUDE" STRING,
    "START STATION LONGITUDE" STRING,
    "END STATION LATITUDE" STRING,
    "END STATION LONGITUDE" STRING,
    METADATA_FILENAME STRING, 
    METADATA_FILE_ROW_NUMBER INT, 
    METADATA_FILE_LAST_MODIFIED TIMESTAMP
);

CREATE OR REPLACE TABLE RAW.CITI_BIKE.WEATHER_NYC (
	DATA VARIANT,
    METADATA_FILENAME STRING, 
    METADATA_FILE_ROW_NUMBER INT, 
    METADATA_FILE_LAST_MODIFIED TIMESTAMP
);

-- mkdir -p ~/.ssh/snowflake && chmod 700 ~/.ssh/snowflake
-- openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out ~/.ssh/snowflake/rsa_key.p8 -nocrypt
-- chmod 600 ~/.ssh/snowflake/rsa_key.p8

-- openssl rsa -in ~/.ssh/snowflake/rsa_key.p8 -pubout -out ~/.ssh/snowflake/rsa_key.pub

-- cat ~/.ssh/snowflake/rsa_key.pub

-- USE ROLE SECURITYADMIN;
-- ALTER USER clay01 SET RSA_PUBLIC_KEY = 'MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A...';


--------------------------------------------------------------------------
-- Stages and File Formats
--------------------------------------------------------------------------

USE ROLE ROLE_INGESTION;
CREATE OR REPLACE STAGE RAW.CITI_BIKE.AZURE_CITI_BIKE
STORAGE_INTEGRATION = citi_bike_storage_integration
URL = 'azure://citibike4clay.blob.core.windows.net/citi-bike/';

CREATE OR REPLACE STAGE RAW.CITI_BIKE.S3_NYC_WEATHER
url = 's3://snowflake-workshop-lab/weather-nyc';

CREATE OR REPLACE FILE FORMAT RAW.CITI_BIKE.FF_CSV_01
    TYPE = CSV
    FIELD_DELIMITER = ','
    NULL_IF = ('NULL', 'null')
    EMPTY_FIELD_AS_NULL = true
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    TRIM_SPACE = TRUE
    PARSE_HEADER = TRUE -- Important for match_by_column_name.
    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE; -- This is important for INCLUDE_METADATA.

CREATE OR REPLACE FILE FORMAT RAW.CITI_BIKE.FF_JSON_01
    TYPE = 'JSON';


--------------------------------------------------------------------------
--Ingest data
--------------------------------------------------------------------------

COPY INTO RAW.CITI_BIKE.TRIPS 
FROM @RAW.CITI_BIKE.AZURE_CITI_BIKE
FILE_FORMAT = (FORMAT_NAME = 'RAW.CITI_BIKE.FF_CSV_01')
PATTERN = '.*citibike-tripdata_.*[.]csv'
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (
    METADATA_FILENAME = METADATA$FILENAME,
    METADATA_FILE_ROW_NUMBER = METADATA$FILE_ROW_NUMBER,
    METADATA_FILE_LAST_MODIFIED = METADATA$FILE_LAST_MODIFIED
);

COPY INTO RAW.CITI_BIKE.WEATHER_NYC from (
    SELECT 
        $1
        ,METADATA$FILENAME, METADATA$FILE_ROW_NUMBER, METADATA$FILE_LAST_MODIFIED
    FROM @RAW.CITI_BIKE.S3_NYC_WEATHER
    (FILE_FORMAT => 'RAW.CITI_BIKE.FF_JSON_01', PATTERN => '.*weather_.*[.]json[.]gz')
);

--------------------------------------------------------------------------
--END
--------------------------------------------------------------------------

-- "Snowflake is enforcing strong authentication for all users starting August 31, 2026. 
-- Password authentication is no longer supported for connecting to Snowflake. 
-- Update your credentials to use key-pair for deployment or Auth for development environments."

-- IMPORTANT: dbt Enterprise and Enterprise+ supports OAuth authentication with Snowflake.

-- USE ROLE ACCOUNTADMIN;
-- CREATE OR REPLACE SECURITY INTEGRATION DBT_CLOUD_OAUTH
--   TYPE = OAUTH
--   ENABLED = TRUE
--   OAUTH_CLIENT = CUSTOM
--   OAUTH_CLIENT_TYPE = 'CONFIDENTIAL'
--   OAUTH_REDIRECT_URI = 'https://cloud.getdbt.com/next/auth/snowflake/callback'
--   OAUTH_ALLOW_NON_TLS_REDIRECT_URI = FALSE;

-- SELECT SYSTEM$SHOW_OAUTH_CLIENT_SECRETS('DBT_CLOUD_OAUTH');

-- Key pair authentication:
-- https://github.com/sleekdata/misc-projects/blob/main/snowflake_dbt_key_pair_setup.md
-- In your local terminal matchine:
-- openssl genrsa 2048 | openssl pkcs8 -topk8 -v2 des3 -out rsa_private_key.p8
-- openssl rsa -in rsa_private_key.p8 -pubout -out rsa_public_key.pub
-- cat rsa_public_key.pub
-- cat rsa_private_key.p8
-- then:

-- ALTER USER clay01 SET RSA_PUBLIC_KEY='-----BEGIN PUBLIC KEY-----
-- MIIBIjchange me
-- -----END PUBLIC KEY-----';

-- **Upload the Private Key to dbt:**
-- Go to that **Credentials** page you were looking at, select **Key pair**, and upload the `dbt_key.pem` file.