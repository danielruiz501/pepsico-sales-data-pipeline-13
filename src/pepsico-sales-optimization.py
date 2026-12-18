import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext


# ==========================================
# 1. INITIALIZE SPARK
# ==========================================

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

print("STARTING PEPSICO SPARK OPTIMIZATION")


# ==========================================
# 2. DEFINE S3 PATHS
# ==========================================

input_path = (
    "s3://aws-data-engineer-daniel/"
    "processed/pepsico/sales_detail/"
)

repartition_path = (
    "s3://aws-data-engineer-daniel/"
    "optimization/pepsico/repartitioned/"
)

coalesce_path = (
    "s3://aws-data-engineer-daniel/"
    "optimization/pepsico/coalesced/"
)


# ==========================================
# 3. READ PARQUET DATA
# ==========================================

df = spark.read.parquet(input_path)

total_records = df.count()

print("TOTAL RECORDS:", total_records)

df.printSchema()


# ==========================================
# 4. CHECK ORIGINAL PARTITIONS
# ==========================================

original_partitions = df.rdd.getNumPartitions()

print("ORIGINAL PARTITIONS:", original_partitions)


# ==========================================
# 5. REPARTITION
# ==========================================

df_repartitioned = df.repartition(4)

repartition_count = df_repartitioned.rdd.getNumPartitions()

print("REPARTITION PARTITIONS:", repartition_count)

(
    df_repartitioned.write
    .mode("overwrite")
    .parquet(repartition_path)
)

print("REPARTITION DATA SAVED")


# ==========================================
# 6. COALESCE
# ==========================================

df_coalesced = df_repartitioned.coalesce(2)

coalesce_count = df_coalesced.rdd.getNumPartitions()

print("COALESCE PARTITIONS:", coalesce_count)

(
    df_coalesced.write
    .mode("overwrite")
    .parquet(coalesce_path)
)

print("COALESCE DATA SAVED")


# ==========================================
# 7. COMPARE RESULTS
# ==========================================

print("======================================")
print("PEPSICO SPARK OPTIMIZATION RESULTS")
print("======================================")

print("Total records:", total_records)
print("Original partitions:", original_partitions)
print("After repartition:", repartition_count)
print("After coalesce:", coalesce_count)

print("Repartition output:", repartition_path)
print("Coalesce output:", coalesce_path)

print("OPTIMIZATION EXERCISE COMPLETED")

job.commit()
