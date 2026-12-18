# Dataset Information

## Dataset Name

`pepsico_sales_2026.csv`

## Description

This project uses a simulated retail sales dataset containing 1,000 transactions and 14 columns.

The dataset represents fictional sales transactions involving products inspired by the PepsiCo product portfolio.

All monetary values are expressed in Mexican pesos (MXN).

## Data Source

The dataset was created for educational and portfolio purposes.

It does not contain real PepsiCo sales information or confidential business data.

## Storage Location

The original CSV file is stored in Amazon S3:

```text
s3://aws-data-engineer-daniel/raw/pepsico/pepsico_sales_2026.csv
```

## Data Processing

The dataset is processed using AWS Glue 6.0 and PySpark.

The ETL pipeline generates two main outputs:

- `sales_detail`: cleaned transaction-level records.
- `sales_summary`: aggregated sales metrics.

The processed datasets are stored in Amazon S3 in Apache Parquet format.

## Important Note

The original CSV dataset is not included in this GitHub repository.

This repository contains the source code, SQL queries, documentation, architecture diagram, and project screenshots.

To reproduce the workflow, upload the source CSV file to the S3 location specified above and configure the AWS resources accordingly.
