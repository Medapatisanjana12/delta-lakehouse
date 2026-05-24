from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

spark.sql("""
OPTIMIZE delta.`s3a://data/warehouse/products`
ZORDER BY (product_id)
""")

print("✅ OPTIMIZE with Z-ORDER completed")

spark.stop()
