from pyspark.sql import SparkSession
from pyspark.sql.types import *

spark = SparkSession.builder.appName("SalesStream").getOrCreate()

schema = StructType([
    StructField("sale_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("sale_date", StringType(), True),
])

sales_stream = (
    spark.readStream
    .schema(schema)
    .option("header", "true")
    .csv("/app/data/sales")   # 👈 DIRECTORY
)

query = (
    sales_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "s3a://data/checkpoints/sales")
    .start("s3a://data/warehouse/sales")
)

query.processAllAvailable()
query.stop()

spark.stop()
