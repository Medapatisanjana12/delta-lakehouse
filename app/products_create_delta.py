from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateProductsDelta")
    .getOrCreate()
)

products = spark.read.csv(
    "/app/data/products.csv",
    header=True,
    inferSchema=True
)

products.write \
    .format("delta") \
    .mode("overwrite") \
    .save("s3a://data/warehouse/products")

print("✅ Products table created as Delta")

spark.stop()
