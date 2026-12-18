# ETL Workflow – PepsiCo Sales Data Pipeline

## 1. Project Overview

This document describes the ETL workflow implemented for the PepsiCo Sales Data Pipeline using AWS services and Apache Spark.

The pipeline extracts simulated retail sales data from Amazon S3, transforms and validates the records using AWS Glue and PySpark, and stores the processed datasets in Parquet format.

## 2. Data Flow

The pipeline follows these stages:

1. **Data Ingestion:** The original CSV dataset is uploaded to Amazon S3.
2. **Data Extraction:** AWS Glue reads the CSV file from the raw S3 location.
3. **Data Transformation:** PySpark converts data types, removes duplicates, validates records, and calculates sales metrics.
4. **Data Storage:** The cleaned transaction-level dataset is written to S3 in Parquet format.
5. **Data Aggregation:** PySpark groups sales data by product, category, region, year, and month.
6. **Summary Storage:** The aggregated dataset is written to a separate S3 location in Parquet format.
7. **Data Catalog:** AWS Glue Crawlers discover the Parquet datasets and register tables in the Glue Data Catalog.
8. **Analytics:** Amazon Athena queries the cataloged tables using SQL.

## 3. Amazon S3 Architecture

The project uses the following S3 folder structure:

```text
aws-data-engineer-daniel/
│
├── raw/
│   └── pepsico/
│       └── pepsico_sales_2026.csv
│
├── processed/
│   └── pepsico/
│       ├── sales_detail/
│       └── sales_summary/
│
└── optimization/
    └── pepsico/
        ├── repartitioned/
        └── coalesced/
```

## 4. ETL Processing

The AWS Glue job `pepsico-sales-etl` performs the main data processing operations.

### Extraction

Reads the original CSV file from Amazon S3.

### Transformation

- Converts columns into appropriate data types.
- Removes duplicate transactions.
- Filters invalid and incomplete records.
- Calculates gross sales and net sales.
- Creates year and month columns for partitioning.

### Loading

Writes two Parquet datasets:

- `sales_detail`: cleaned transaction-level data.
- `sales_summary`: aggregated sales metrics.

Both datasets are partitioned by `sale_year` and `sale_month`.

## 5. Data Catalog and Analytics

AWS Glue Crawlers discover the generated Parquet files and create the following tables in the `pepsico_analytics` database:

- `sales_detail`
- `sales_summary`

Amazon Athena is used to analyze the data through SQL queries, including:

- Total transaction counts.
- Top-performing products.
- Sales performance by region.
- Monthly sales summaries.
- Partition pruning analysis.

## 6. Spark Optimization

A second AWS Glue job, `pepsico-sales-optimization`, demonstrates Spark partition management.

### Repartition

```python
df_repartitioned = df.repartition(4)
```

Redistributes the data into four partitions. This operation can trigger a shuffle.

### Coalesce

```python
df_coalesced = df_repartitioned.coalesce(2)
```

Reduces the number of partitions to two, generally avoiding a full shuffle.

Both outputs are saved in separate S3 locations for comparison.

## 7. Technologies Used

- Amazon S3
- AWS Glue 6.0
- AWS Glue Data Catalog
- AWS Glue Crawlers
- Apache Spark
- PySpark
- Apache Parquet
- Amazon Athena
- SQL

## 8. Final Result

The project demonstrates an end-to-end batch data engineering workflow on AWS, covering data ingestion, ETL processing, data quality validation, columnar storage, cataloging, SQL analytics, and Spark partition optimization.
