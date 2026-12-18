import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql import functions as F


# =====================================================
# 1. INITIALIZE GLUE JOB
# =====================================================

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

print("====================================")
print("STARTING PEPSICO SALES ETL PIPELINE")
print("====================================")


# =====================================================
# 2. DEFINE S3 PATHS
# =====================================================

input_path = (
    "s3://aws-data-engineer-daniel/"
    "raw/pepsico/pepsico_sales_2026.csv"
)

detail_output_path = (
    "s3://aws-data-engineer-daniel/"
    "processed/pepsico/sales_detail/"
)

summary_output_path = (
    "s3://aws-data-engineer-daniel/"
    "processed/pepsico/sales_summary/"
)


# =====================================================
# 3. EXTRACT - READ CSV FROM S3
# =====================================================

print("STEP 1: Reading CSV from Amazon S3")

df_raw = (
    spark.read
    .option("header", "true")
    .option("encoding", "UTF-8")
    .option("inferSchema", "false")
    .csv(input_path)
)

df_raw = df_raw.toDF(
    *[c.replace("\ufeff", "").strip() for c in df_raw.columns]
)

raw_count = df_raw.count()

print("Raw records:", raw_count)

df_raw.printSchema()


# =====================================================
# 4. TRANSFORM - CONVERT DATA TYPES
# =====================================================

print("STEP 2: Converting data types")

df = (
    df_raw
    .withColumn(
        "sale_date",
        F.to_date(F.col("sale_date"), "yyyy-MM-dd")
    )
    .withColumn(
        "units_sold",
        F.col("units_sold").cast("integer")
    )
    .withColumn(
        "unit_price_mxn",
        F.col("unit_price_mxn").cast("double")
    )
    .withColumn(
        "discount_pct",
        F.col("discount_pct").cast("double")
    )
    .withColumn(
        "gross_sales_mxn",
        F.col("gross_sales_mxn").cast("double")
    )
    .withColumn(
        "net_sales_mxn",
        F.col("net_sales_mxn").cast("double")
    )
)


# =====================================================
# 5. DATA QUALITY - CLEAN DATA
# =====================================================

print("STEP 3: Cleaning and validating records")

df = df.dropDuplicates(["transaction_id"])

df = df.filter(
    (F.col("transaction_id").isNotNull()) &
    (F.col("sale_date").isNotNull()) &
    (F.col("product_id").isNotNull()) &
    (F.col("product_name").isNotNull()) &
    (F.col("category").isNotNull()) &
    (F.col("region").isNotNull()) &
    (F.col("units_sold").isNotNull()) &
    (F.col("unit_price_mxn").isNotNull()) &
    (F.col("discount_pct").isNotNull()) &
    (F.col("units_sold") > 0) &
    (F.col("unit_price_mxn") >= 0) &
    (F.col("discount_pct").between(0, 1))
)

clean_count = df.count()

print("Clean records:", clean_count)
print("Removed records:", raw_count - clean_count)


# =====================================================
# 6. TRANSFORM - CALCULATE SALES
# =====================================================

print("STEP 4: Calculating sales metrics")

df = (
    df
    .withColumn(
        "gross_sales_mxn",
        F.round(
            F.col("units_sold") * F.col("unit_price_mxn"), 2
        )
    )
    .withColumn(
        "net_sales_mxn",
        F.round(
            F.col("gross_sales_mxn") *
            (1 - F.col("discount_pct")), 2
        )
    )
    .withColumn(
        "sale_year",
        F.year(F.col("sale_date"))
    )
    .withColumn(
        "sale_month",
        F.month(F.col("sale_date"))
    )
)


# =====================================================
# 7. LOAD - WRITE SALES DETAIL AS PARQUET
# =====================================================

print("STEP 5: Writing sales detail to S3")

(
    df.write
    .mode("overwrite")
    .partitionBy("sale_year", "sale_month")
    .parquet(detail_output_path)
)

print("Sales detail successfully saved")


# =====================================================
# 8. TRANSFORM - CREATE SALES SUMMARY
# =====================================================

print("STEP 6: Creating sales summary")

df_summary = (
    df.groupBy(
        "product_id",
        "product_name",
        "category",
        "region",
        "sale_year",
        "sale_month"
    )
    .agg(
        F.count("transaction_id").alias("total_transactions"),
        F.sum("units_sold").alias("total_units_sold"),
        F.round(
            F.sum("gross_sales_mxn"), 2
        ).alias("total_gross_sales_mxn"),
        F.round(
            F.sum("net_sales_mxn"), 2
        ).alias("total_net_sales_mxn"),
        F.round(
            F.avg("unit_price_mxn"), 2
        ).alias("average_unit_price_mxn")
    )
)

summary_count = df_summary.count()

print("Summary records:", summary_count)


# =====================================================
# 9. LOAD - WRITE SUMMARY AS PARQUET
# =====================================================

print("STEP 7: Writing sales summary to S3")

(
    df_summary.write
    .mode("overwrite")
    .partitionBy("sale_year", "sale_month")
    .parquet(summary_output_path)
)

print("Sales summary successfully saved")


# =====================================================
# 10. PIPELINE EXECUTION SUMMARY
# =====================================================

print("====================================")
print("PEPSICO SALES ETL COMPLETED")
print("====================================")

print("Raw records:", raw_count)
print("Clean records:", clean_count)
print("Removed records:", raw_count - clean_count)
print("Summary records:", summary_count)

print("Detail output:", detail_output_path)
print("Summary output:", summary_output_path)

print("====================================")

job.commit()
