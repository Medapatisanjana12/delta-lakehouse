from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CustomersIngestion")
    .getOrCreate()
)

print("✅ Spark session created for customers")

# Sample customers data
customers_data = [
    (1, "Alice", "alice@gmail.com"),
    (2, "Bob", "bob@gmail.com"),
    (3, "Charlie", "charlie@gmail.com")
]

columns = ["customer_id", "name", "email"]

df = spark.createDataFrame(customers_data, columns)

# Write as Delta table to MinIO
df.write.format("delta") \
    .mode("overwrite") \
    .save("s3a://data/warehouse/customers")

print("✅ Customers Delta table created at s3a://data/warehouse/customers")

spark.stop()
