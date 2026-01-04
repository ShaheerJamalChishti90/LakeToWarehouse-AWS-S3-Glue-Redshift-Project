# AWS S3 Data Lake to Snowflake Warehouse Pipeline

## Project Overview

This project implements a serverless, production-grade ETL pipeline that seamlessly integrates an AWS Data Lake with a Snowflake Data Warehouse. It automates the extraction, transformation, and loading (ETL) of raw data stored in Amazon S3, processes it using AWS Glue (serverless Spark), and orchestrates the final ingestion into Snowflake for high-performance analytics. The architecture is designed to be scalable, fault-tolerant, and fully automated using AWS EventBridge and Glue Workflows.

## Architecture

The data flow follows a "Lake-House" pattern, moving from raw storage to a curated lake, and finally to a data warehouse:

1. **Ingestion Layer:** Raw CSV and JSON data is uploaded to an Amazon S3 "Landing Zone".
2. **Discovery Layer:** AWS Glue Crawlers automatically scan the S3 buckets to infer schemas and populate the AWS Glue Data Catalog.
3. **Transformation Layer:** AWS Glue Jobs (PySpark) clean, normalize, and partition the data. The transformed data is written back to a "Curated Zone" in S3 in Parquet format for optimized performance.
4. **Ad-Hoc Query Layer:** Amazon Athena is configured to allow direct SQL querying of the data residing in the S3 Data Lake before it reaches the warehouse.
5. **Loading Layer:** Snowflake detects new files in the Curated Zone via External Stages and ingests them into managed tables for final reporting.
6. **Orchestration:** The entire workflow is triggered and managed via AWS Glue Workflows and EventBridge schedules.

## Tech Stack

* **Cloud Provider:** Amazon Web Services (AWS)
* **Storage:** Amazon S3 (Raw & Curated Zones)
* **ETL & Compute:** AWS Glue (Crawlers, Data Catalog, PySpark Jobs)
* **Query Engine:** Amazon Athena
* **Data Warehouse:** Snowflake (External Stages, Snowpipe)
* **Orchestration:** AWS Glue Workflows, Amazon EventBridge
* **Infrastructure as Code:** AWS CloudFormation (optional)
* **Language:** Python (PySpark, Boto3), SQL

## Repository Structure

```text
lake-to-warehouse-pipeline/
├── etl_jobs/
│   └── glue_transform_job.py      # PySpark logic for data cleaning
├── infrastructure/
│   └── cloudformation_template.yaml # AWS resource definitions
├── scripts/
│   └── snowflake_setup.sql        # SQL to create DB, Schema, and Stages
├── data/
│   └── sample_data/               # Sample CSVs for testing
├── config/
│   └── glue_workflow_config.json  # Workflow dependency definitions
└── README.md                      # Project documentation

```

## Prerequisites

* AWS Account with permissions for Glue, S3, Athena, and IAM.
* Snowflake Account (Standard or Enterprise).
* AWS CLI installed and configured.
* SnowSQL or a Snowflake Worksheet interface.

## Setup & Deployment

### 1. AWS Infrastructure Setup

1. **S3 Buckets:** Create two S3 buckets: one for raw data (`my-datalake-raw`) and one for curated data (`my-datalake-curated`).
2. **IAM Roles:** Create an IAM role for AWS Glue with `AWSGlueServiceRole`, `AmazonS3FullAccess`, and `AmazonAthenaFullAccess` policies.

### 2. Glue Configuration

1. **Crawler:** Create a Glue Crawler pointing to the raw S3 bucket. Run it to generate the initial Data Catalog table.
2. **Job:** Create a Glue Job (Spark script) using the code in `etl_jobs/glue_transform_job.py`. Configure it to read from the raw catalog table and write Parquet files to the curated S3 bucket.

### 3. Snowflake Configuration

Execute the following SQL commands in Snowflake to prepare the destination:

```sql
-- Create Database and Schema
CREATE DATABASE IF NOT EXISTS ETL_DEMO_DB;
CREATE SCHEMA IF NOT EXISTS RETAIL_SCHEMA;

-- Create Storage Integration (Connects Snowflake to AWS S3)
CREATE OR REPLACE STORAGE INTEGRATION s3_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = S3
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::your-account-id:role/snowflake-role'
  STORAGE_ALLOWED_LOCATIONS = ('s3://my-datalake-curated/');

-- Create External Stage
CREATE OR REPLACE STAGE my_s3_stage
  URL = 's3://my-datalake-curated/'
  STORAGE_INTEGRATION = s3_int
  FILE_FORMAT = (TYPE = PARQUET);

```

### 4. Pipeline Execution

1. Upload a raw CSV file to the `raw` S3 bucket.
2. Trigger the Glue Workflow (Crawler -> Job).
3. Once the job completes, verify that Parquet files exist in the `curated` S3 bucket.
4. Run the `COPY INTO` command in Snowflake or configure Snowpipe to auto-ingest the data.

## Verification

* **Athena:** Go to the Athena console and run `SELECT * FROM "glue_database"."raw_table" limit 10;` to verify the Data Lake is queryable.
* **Snowflake:** Run `SELECT * FROM RETAIL_SCHEMA.FINAL_TABLE;` to confirm the data has been loaded into the warehouse.
