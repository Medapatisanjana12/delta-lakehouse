from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("SalesBatchBootstrap")
    .getOrCreate()
)

print("🚀 Bootstrapping sales Delta table (batch mode)")

sales = spark.read.csv(
    "/app/data/sales",
    header=True,
    inferSchema=True
)

sales.write.format("delta") \
    .mode("overwrite") \
    .save("s3a://data/warehouse/sales")

print("✅ Sales Delta table created successfully")

spark.stop()
