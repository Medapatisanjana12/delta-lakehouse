from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("CustomersBatch").getOrCreate()

customers = spark.read.csv(
    "/app/data/customers",
    header=True,
    inferSchema=True
)

customers.write.format("delta") \
    .mode("overwrite") \
    .save("s3a://data/warehouse/customers")

spark.stop()
