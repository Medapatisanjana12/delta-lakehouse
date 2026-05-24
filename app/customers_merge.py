from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CustomersMerge")
    .getOrCreate()
)

# Read base customers
customers = spark.read.csv(
    "/app/data/customers.csv",
    header=True,
    inferSchema=True
)

# Write customers as Delta
customers.write \
    .format("delta") \
    .mode("overwrite") \
    .save("s3a://data/warehouse/customers")

# Read updates
updates = spark.read.csv(
    "/app/data/updates.csv",
    header=True,
    inferSchema=True
)

updates.createOrReplaceTempView("updates")

# MERGE (UPSERT)
spark.sql("""
MERGE INTO delta.`s3a://data/warehouse/customers` c
USING updates u
ON c.customer_id = u.customer_id
WHEN MATCHED THEN
  UPDATE SET
    c.email = u.email,
    c.last_updated_date = u.last_updated_date
WHEN NOT MATCHED THEN
  INSERT (
    customer_id,
    email,
    last_updated_date
  )
  VALUES (
    u.customer_id,
    u.email,
    u.last_updated_date
  )
""")

customers.printSchema()
updates.printSchema()

spark.stop()
