from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ConvertProductsToDelta")
    .getOrCreate()
)

# Convert existing Parquet table to Delta
spark.sql("""
CONVERT TO DELTA parquet.`s3a://data/warehouse/products`
""")

print("✅ Products table converted to Delta format")

spark.stop()
