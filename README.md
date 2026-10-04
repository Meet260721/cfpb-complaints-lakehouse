# CFPB Consumer Complaints Lakehouse

An end-to-end Data Engineering project that builds an automated lakehouse pipeline for Consumer Financial Protection Bureau (CFPB) consumer complaint data using AWS, Databricks, PySpark, Delta Lake, and Unity Catalog.

The pipeline processes more than **17 million consumer complaint records**, supports incremental daily ingestion, applies data quality and transformation logic through Bronze, Silver, and Gold layers, and serves analytics-ready datasets to a Databricks dashboard.

## Architecture

```markdown

## Architecture

![CFPB Consumer Complaints Lakehouse Architecture](architecture/cfpb_lakehouse_architecture.png)
```text
CFPB Consumer Complaint API
...

```text
CFPB Consumer Complaint API
          |
          v
   Amazon EventBridge
     Daily Schedule
          |
          v
      AWS Lambda
          |
          |  Extract + Validate + Deduplicate
          v
      Amazon S3
   Raw Incremental Data
          |
          v
   Databricks Workflow
          |
          v
    Bronze Delta Layer
          |
          |  MERGE by complaint_id
          v
    Silver Delta Layer
          |
          |  Clean + Standardize + Validate
          v
     Gold Delta Layer
          |
          |  Business Aggregations
          v
 Databricks SQL Dashboard
```

## Technologies

- Python
- PySpark
- SQL
- AWS Lambda
- Amazon S3
- Amazon EventBridge
- Databricks
- Delta Lake
- Unity Catalog
- Databricks Workflows
- Databricks SQL
- Git / GitHub

## Data Source

The project uses the public **Consumer Complaint Database** provided by the Consumer Financial Protection Bureau (CFPB).

Complaint data includes information such as:

- Financial product
- Consumer issue
- Company
- State
- Submission channel
- Company response
- Timely response status
- Complaint dates
- Complaint ID

## Lakehouse Design

The project follows the **Medallion Architecture**.

### Bronze Layer

The Bronze layer stores raw complaint records while preserving the source data structure.

Historical CFPB data is initially loaded from Amazon S3 into a Delta table.

Daily incremental records are retrieved from the CFPB API and merged into Bronze using `complaint_id` as the unique identifier.

Delta Lake `MERGE` provides idempotent processing so rerunning the same data does not create duplicate complaints.

### Silver Layer

The Silver layer cleans and standardizes the Bronze data.

Transformations include:

- Converting complaint dates to proper date types
- Standardizing column names
- Trimming company names
- Handling selected missing values
- Removing duplicate complaint IDs
- Validating complaint date ordering
- Preserving nullable business fields when missing values are meaningful

Incremental records are merged into Silver using `complaint_id`.

### Gold Layer

The Gold layer contains analytics-ready aggregations generated from the complete Silver dataset.

Gold tables include:

- Complaints by product
- Complaints by state
- Complaints by company
- Complaints by month
- Timely response distribution
- Complaints by issue
- Complaints by submission channel
- Complaints by company response
- Complaints by product and issue

These tables provide optimized datasets for dashboard queries and business analysis.

## Automated Incremental Pipeline

The pipeline runs automatically every day.

```text
10:00 UTC
EventBridge
    |
    v
AWS Lambda
    |
    v
CFPB API
    |
    v
Amazon S3

10:30 UTC
Databricks Workflow
    |
    v
Bronze MERGE
    |
    v
Silver MERGE
    |
    v
Gold Refresh
```

AWS Lambda retrieves the previous day's complaints from the CFPB API.

The data is validated and deduplicated before being written to a date-partitioned S3 path:

```text
raw/complaints/incremental/
    year=YYYY/
        month=MM/
            day=DD/
                complaints.json
```

The Databricks workflow then processes that day's partition.

## Data Quality

Several safeguards are included in the pipeline:

- Deduplication using `complaint_id`
- Source record-count validation
- Date type validation
- Complaint date-order validation
- Schema standardization
- Delta Lake MERGE-based idempotency
- Controlled handling of missing values
- API pagination safety checks

The Lambda ingestion fails before writing data if the downloaded unique record count does not match the count reported by the CFPB API.

## Security

Databricks accesses Amazon S3 without storing AWS access keys in notebooks.

The project uses:

- AWS IAM role-based access
- Databricks Unity Catalog Storage Credentials
- Unity Catalog External Locations
- Least-privilege S3 permissions
- S3 Block Public Access

This avoids embedding long-lived AWS credentials in application or notebook code.

## Analytics Dashboard

A Databricks SQL dashboard was created on top of the Gold layer.

The dashboard includes:

- Total complaints
- Timely response rate
- Total companies
- Complaints by financial product
- Top states by complaint volume
- Monthly complaint trends
- Timely response distribution
- Top companies
- Top consumer issues

## Project Structure

```text
cfpb-complaints-lakehouse/
|
├── ingestion/
│   ├── api_client/
│   │   └── test_cfpb_pagination.py
│   └── lambda/
│       └── lambda_function.py
|
├── databricks/
│   ├── bronze/
│   │   ├── 01_bronze_complaints.py
│   │   └── 02_incremental_bronze.py
│   └── gold/
│       └── 03_incremental_gold.py
|
├── architecture/
├── docs/
├── sql/
├── tests/
├── .gitignore
└── README.md
```

## Scale

The lakehouse processes more than **17 million CFPB complaint records**.

The architecture separates historical ingestion from daily incremental processing so the complete historical dataset does not need to be re-ingested every day.

## Idempotency

Both Bronze and Silver incremental pipelines use Delta Lake `MERGE` operations based on `complaint_id`.

This means the same incremental file can be processed again without creating duplicate complaint records.

## Current Limitation

The CFPB API pagination mechanism used by the ingestion function is protected by a **10,000-record daily safety limit**.

If the API reports more than 10,000 complaints for a single target date, the Lambda function intentionally fails rather than risk silently ingesting an incomplete dataset.

A production enhancement could replace this limitation with a more advanced partitioning or ingestion strategy.

## Future Improvements

Potential improvements include:

- Rolling multi-day ingestion for late-arriving complaints
- Event-driven orchestration between AWS and Databricks
- Automated pipeline failure notifications
- Data quality monitoring and alerting
- Incremental Gold-table processing
- Infrastructure as Code using Terraform
- CI/CD for Lambda and Databricks deployments

## Key Engineering Concepts Demonstrated

This project demonstrates practical experience with:

- ETL/ELT pipeline development
- Cloud data lake architecture
- Medallion architecture
- Incremental data ingestion
- REST API ingestion
- Distributed data processing with PySpark
- Delta Lake upserts
- Idempotent pipelines
- Data quality validation
- AWS serverless services
- Databricks workflow orchestration
- Unity Catalog governance
- Analytical data modeling
- Dashboard development
