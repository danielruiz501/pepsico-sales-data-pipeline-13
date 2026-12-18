# PepsiCo Sales Data Pipeline

## AWS Data Engineering Project

An end-to-end Data Engineering project built with Amazon Web Services (AWS), Apache Spark (PySpark), and Amazon Athena.

This project simulates a PepsiCo sales data pipeline, processing transactional data through an ETL workflow using AWS Glue. The pipeline transforms raw CSV data into optimized Apache Parquet files stored in Amazon S3, registers datasets in the AWS Glue Data Catalog, and enables analytical SQL queries through Amazon Athena.

### Project Objectives

- Build an end-to-end ETL pipeline using AWS Glue and Apache Spark.
- Process and transform sales data using PySpark.
- Implement data quality validation and cleaning.
- Store optimized datasets in Apache Parquet format.
- Organize data using Amazon S3 partitions.
- Create metadata tables using AWS Glue Crawlers and Data Catalog.
- Perform analytical queries using Amazon Athena.
- Explore Spark partition optimization with `repartition()` and `coalesce()`.

**Note:** This project uses simulated sales data for educational and portfolio purposes. It is not official PepsiCo sales data.


---

## Architecture Overview

The pipeline follows an end-to-end data engineering architecture using AWS managed services.

### Data Flow

1. **Data Source:** Simulated PepsiCo sales transactions stored in CSV format.
2. **Amazon S3 (Raw Layer):** Stores the original CSV dataset.
3. **AWS Glue 6.0:** Executes PySpark ETL jobs to clean, transform, and aggregate sales data.
4. **Amazon S3 (Processed Layer):** Stores transformed datasets in Apache Parquet format.
5. **AWS Glue Data Catalog:** Stores metadata and table definitions discovered by Glue Crawlers.
6. **Amazon Athena:** Executes SQL queries for analytical reporting.

### Architecture Diagram

![PepsiCo Sales Data Pipeline Architecture](architecture.png)

### Data Lake Structure

```text
Amazon S3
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


---

## AWS Services & Technologies

The project uses the following AWS services and technologies:

| Technology | Purpose |
|---|---|
| Amazon S3 | Cloud storage for raw and processed datasets. |
| AWS Glue 6.0 | Managed ETL service for data processing. |
| Apache Spark | Distributed data processing engine. |
| PySpark | Python API used to transform and analyze datasets. |
| Apache Parquet | Columnar storage format for analytical workloads. |
| AWS Glue Crawlers | Automatically discover schemas and data structures. |
| AWS Glue Data Catalog | Centralized metadata repository for analytical tables. |
| Amazon Athena | Serverless SQL query engine for data analysis. |
| GitHub | Source code version control and project documentation. |

### Core Technical Skills

- ETL Pipeline Development
- Data Cleansing and Transformation
- Data Quality Validation
- Data Aggregation
- Data Lake Architecture
- Data Partitioning
- SQL Analytics
- Spark Performance Optimization
- Cloud Data Engineering


---

## ETL Process – PySpark Implementation

The ETL pipeline was developed using Python and Apache Spark (PySpark) running on AWS Glue 6.0.

### 1. Extract

The pipeline reads the original CSV dataset from Amazon S3.

**Source:**
```text
s3://aws-data-engineer-daniel/raw/pepsico/pepsico_sales_2026.csv
```

### 2. Transform

PySpark performs the following data transformation operations:

- Converts columns into appropriate data types.
- Removes duplicate transactions using transaction IDs.
- Filters records containing null values in essential fields.
- Validates sales quantities, prices, and discount percentages.
- Calculates gross and net sales.
- Extracts year and month from transaction dates.

**Calculated Metrics:**

- Gross Sales = Units Sold × Unit Price
- Net Sales = Gross Sales × (1 - Discount Percentage)

### 3. Aggregate

The pipeline groups sales data by:

- Product ID and product name.
- Product category.
- Sales region.
- Year and month.

The aggregation generates:

- Total transactions.
- Total units sold.
- Total gross sales.
- Total net sales.
- Average unit price.

### 4. Load

The transformed datasets are stored in Amazon S3 using Apache Parquet format.

**Output datasets:**

| Dataset | Description |
|---|---|
| sales_detail | Cleaned transactional sales data. |
| sales_summary | Aggregated sales metrics by product, region, and month. |

**Output location:**
```text
s3://aws-data-engineer-daniel/processed/pepsico/
```

Both datasets are partitioned by year and month to support efficient analytical queries.

### ETL Workflow

```text
Extract CSV from Amazon S3
          |
          v
Convert Data Types
          |
          v
Data Quality Validation
          |
          v
Calculate Sales Metrics
          |
          v
Aggregate Sales Data
          |
          v
Write Parquet Files to S3
```


---

## Data Catalog & SQL Analytics

### AWS Glue Data Catalog

AWS Glue Crawlers were used to automatically discover the schema and register the processed Parquet datasets in the AWS Glue Data Catalog.

**Database:** `pepsico_analytics`

**Registered Tables:**

| Table | Description |
|---|---|
| sales_detail | Cleaned transactional sales records. |
| sales_summary | Aggregated sales information. |

### Amazon Athena – SQL Analytics

Amazon Athena was used to query the registered datasets using standard SQL.

The following analytical queries were implemented:

**1. Total Sales Transactions**

```sql
SELECT COUNT(*) AS total_transactions
FROM pepsico_analytics.sales_detail;
```

**2. Top Products by Revenue**

```sql
SELECT
    product_name,
    category,
    SUM(total_units_sold) AS total_units,
    SUM(total_net_sales_mxn) AS total_revenue_mxn
FROM pepsico_analytics.sales_summary
GROUP BY product_name, category
ORDER BY total_revenue_mxn DESC;
```

**3. Sales Performance by Region**

```sql
SELECT
    region,
    SUM(total_units_sold) AS units_sold,
    SUM(total_net_sales_mxn) AS revenue_mxn
FROM pepsico_analytics.sales_summary
GROUP BY region
ORDER BY revenue_mxn DESC;
```

**4. Monthly Sales Analysis**

```sql
SELECT
    sale_year,
    sale_month,
    SUM(total_net_sales_mxn) AS monthly_revenue
FROM pepsico_analytics.sales_summary
GROUP BY sale_year, sale_month
ORDER BY sale_year, sale_month;
```

### Query Optimization – Partition Pruning

The processed datasets were partitioned by year and month.

Partition pruning was tested in Amazon Athena by filtering the partition columns.

```sql
SELECT
    product_name,
    SUM(total_units_sold) AS total_units,
    SUM(total_net_sales_mxn) AS revenue
FROM pepsico_analytics.sales_summary
WHERE sale_year = '2026'
  AND sale_month = '1'
GROUP BY product_name
ORDER BY revenue DESC;
```

This optimization reduces the amount of data scanned by reading only the relevant partitions.


---

## Spark Optimization

A second AWS Glue Job was developed to explore Apache Spark partition management and data distribution techniques.

**Job name:** `pepsico-sales-optimization`

### Repartition()

The `repartition()` function redistributes data across partitions using a Shuffle operation.

In this project, the DataFrame was repartitioned into four partitions.

```python
df_repartitioned = df.repartition(4)
```

### Coalesce()

The `coalesce()` function reduces the number of partitions while generally avoiding a full Shuffle operation.

The repartitioned DataFrame was reduced to two partitions.

```python
df_coalesced = df_repartitioned.coalesce(2)
```

### Optimization Results

| Operation | Partitions |
|---|---:|
| Original DataFrame | Dynamic |
| repartition(4) | 4 |
| coalesce(2) | 2 |

### Output Datasets

The resulting Parquet datasets were stored in Amazon S3:

```text
optimization/
└── pepsico/
    ├── repartitioned/
    └── coalesced/
```

### Key Concepts

- Partition management in Apache Spark.
- Data redistribution.
- Shuffle operations.
- Reducing the number of output files.
- Understanding distributed data processing.


---

## Project Screenshots

### 1. Amazon S3 – Raw Data
![Amazon S3 Raw Data](screenshots/01-s3-raw.png)

### 2. AWS Glue – Job Configuration
![Glue Job Configuration](screenshots/02-glue-job.png)

### 3. PySpark ETL Implementation
![PySpark ETL Script](screenshots/03-pyspark-script.png)

### 4. AWS Glue – Successful ETL Execution
![Glue ETL Succeeded](screenshots/04-etl-succeeded.png)

### 5. Amazon S3 – Processed Parquet Data
![Processed Parquet Data](screenshots/05-s3-parquet.png)

### 6. AWS Glue Data Catalog
![Glue Data Catalog](screenshots/06-glue-catalog.png)

### 7. Amazon Athena – Sales Analysis
![Athena Sales Analysis](screenshots/07-athena-results.png)

### 8. Amazon Athena – Query Statistics
![Athena Query Statistics](screenshots/08-athena-stats.png)

### 9. Apache Spark – Optimization Job
![Spark Optimization Job](screenshots/09-spark-optimization.png)

### 10. Amazon S3 – Optimization Results
![Spark Optimization Results](screenshots/10-s3-optimization.png)


---

## Conclusion

This project provided hands-on experience in designing and implementing an end-to-end Data Engineering pipeline using AWS services and Apache Spark.

Throughout the project, I developed practical skills in data extraction, transformation, data quality validation, data aggregation, and analytical processing.

I successfully implemented ETL workflows using AWS Glue 6.0 and PySpark, stored processed datasets in Apache Parquet format on Amazon S3, registered tables in AWS Glue Data Catalog, and performed analytical SQL queries using Amazon Athena.

Additionally, I explored Spark partition optimization techniques using `repartition()` and `coalesce()`, as well as query optimization through Partition Pruning in Athena.

This project strengthened my understanding of cloud-based Data Engineering architectures, distributed data processing, and analytical data workflows.

**Key takeaway:** Building scalable and efficient data pipelines requires combining data processing, storage optimization, metadata management, and analytical capabilities.


---

## Author

**Daniel Ruiz López**  
AWS Data Engineer

I am passionate about Cloud Computing, Data Engineering, and building data solutions using AWS technologies.

### Contact Information

- **Email:** [danielruizlopez889@gmail.com](mailto:danielruizlopez889@gmail.com)
- **LinkedIn:** [linkedin.com/in/danielruizl](https://www.linkedin.com/in/danielruizl/)
- **GitHub:** [github.com/danielruiz501](https://github.com/danielruiz501)
- **WhatsApp:** [+52 229 172 8291](https://wa.me/522291728291)

---

*Thank you for visiting my project!*








