from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("CustomersTimeTravel").getOrCreate()

print("=== VERSION 0 DATA ===")
spark.sql("""
SELECT customer_id, email
FROM delta.`s3a://data/warehouse/customers`
VERSION AS OF 0
""").show(truncate=False)

print("=== LATEST VERSION DATA ===")
spark.sql("""
SELECT customer_id, email
FROM delta.`s3a://data/warehouse/customers`
""").show(truncate=False)

spark.stop()
