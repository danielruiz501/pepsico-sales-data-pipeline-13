# Data Dictionary – PepsiCo Sales Dataset

## Overview

The `pepsico_sales_2026.csv` dataset contains 1,000 simulated sales transactions for a retail sales analytics project.

The dataset represents fictional sales of products inspired by the PepsiCo product portfolio. All monetary values are expressed in Mexican pesos (MXN).

## Source Data

| Property | Description |
|---|---|
| File name | pepsico_sales_2026.csv |
| Format | CSV |
| Total records | 1,000 |
| Number of columns | 14 |
| Data type | Simulated retail transactions |
| Currency | MXN |

## Column Definitions

| Column | Description |
|---|---|
| transaction_id | Unique identifier for each sales transaction. |
| sale_date | Date when the transaction occurred. |
| product_id | Unique identifier of the product. |
| product_name | Name of the product. |
| category | Product category. |
| region | Geographic sales region. |
| units_sold | Number of units sold. |
| unit_price_mxn | Price per unit in Mexican pesos. |
| discount_pct | Discount applied to the transaction, represented as a decimal. |
| gross_sales_mxn | Gross sales amount before discounts. |
| presentation | Product presentation or package type. |
| city | City where the sales transaction occurred. |
| sales_channel | Channel through which the product was sold. |


## Data Types After Transformation

| Column | Spark Data Type |
|---|---|
| sale_date | Date |
| units_sold | Integer |
| unit_price_mxn | Double |
| discount_pct | Double |
| gross_sales_mxn | Double |
| net_sales_mxn | Double |
| sale_year | Integer |
| sale_month | Integer |

## Data Quality Rules

The ETL pipeline applies the following validation rules:

- Removes duplicate records based on `transaction_id`.
- Excludes records with null values in required fields.
- Requires `units_sold` to be greater than zero.
- Requires `unit_price_mxn` to be greater than or equal to zero.
- Validates that `discount_pct` is between 0 and 1.
- Recalculates gross and net sales values.

## Derived Metrics

**Gross Sales:**

`units_sold * unit_price_mxn`

**Net Sales:**

`gross_sales_mxn * (1 - discount_pct)`

**Partition Columns:**

- `sale_year`
- `sale_month`

## Output Datasets

| Dataset | Format | Description |
|---|---|---|
| sales_detail | Parquet | Cleaned transaction-level sales data. |
| sales_summary | Parquet | Aggregated sales metrics by product, category, region, year, and month. |
