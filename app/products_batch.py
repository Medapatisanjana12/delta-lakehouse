from pyspark.sql import SparkSession
from pyspark.sql.types import *

spark = SparkSession.builder.appName("ProductsBatch").getOrCreate()

schema = StructType([
    StructField("product_id", IntegerType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("stock_quantity", IntegerType(), True)
])

products = spark.read \
    .option("header", "true") \
    .option("inferSchema", "false") \
    .schema(schema) \
    .csv("/app/data/products.csv")

# 🔍 sanity check (important)
products.printSchema()
products.show(5, False)

products.write \
    .format("delta") \
    .mode("overwrite") \
    .partitionBy("category") \
    .save("s3a://data/warehouse/products")

spark.stop()
