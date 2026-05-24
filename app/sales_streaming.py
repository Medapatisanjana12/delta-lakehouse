from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, DoubleType, StringType
)
import time

print("🚀 Starting Sales Streaming Ingestion")

# ---------------------------
# Spark Session
# ---------------------------
spark = (
    SparkSession.builder
    .appName("SalesStreaming")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# ---------------------------
# REQUIRED schema for streaming CSV
# ---------------------------
sales_schema = StructType([
    StructField("sale_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("amount", DoubleType(), True),
    StructField("sale_date", StringType(), True)
])

# ---------------------------
# Read CSV as STREAM
# ---------------------------
sales_stream = (
    spark.readStream
    .schema(sales_schema)              # ⭐ REQUIRED
    .option("header", "true")
    .csv("/app/data/sales")            # folder, not file
)

# ---------------------------
# Write to Delta Lake (MinIO)
# ---------------------------
query = (
    sales_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "s3a://data/checkpoints/sales")
    .start("s3a://data/warehouse/sales")
)

# ---------------------------
# Run for finite duration
# ---------------------------
time.sleep(20)
query.stop()

print("✅ Sales streaming completed successfully")
spark.stop()
