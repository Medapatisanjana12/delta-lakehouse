# from pyspark.sql import SparkSession
# from pyspark.sql.types import StructType, StructField, IntegerType, StringType
# import boto3

# print("🚀 Starting E-Commerce Lakehouse Pipeline")

# # Spark session
# spark = SparkSession.builder \
#     .appName("E-Commerce Lakehouse") \
#     .getOrCreate()

# print("✅ Spark session created")

# # MinIO bucket creation
# s3 = boto3.client(
#     "s3",
#     endpoint_url="http://minio:9000",
#     aws_access_key_id="minioadmin",
#     aws_secret_access_key="minioadmin",
# )

# bucket_name = "data"

# existing_buckets = [b["Name"] for b in s3.list_buckets()["Buckets"]]
# if bucket_name not in existing_buckets:
#     s3.create_bucket(Bucket=bucket_name)
#     print("✅ Bucket 'data' created successfully")
# else:
#     print("ℹ️ Bucket 'data' already exists")

# # Sample products data
# schema = StructType([
#     StructField("product_id", IntegerType(), False),
#     StructField("name", StringType(), False),
#     StructField("category", StringType(), False)
# ])

# data = [
#     (1, "Laptop", "Electronics"),
#     (2, "Shoes", "Fashion"),
#     (3, "Phone", "Electronics")
# ]

# products_df = spark.createDataFrame(data, schema)

# print("🚀 Starting products batch ingestion")

# products_df.write \
#     .format("delta") \
#     .mode("overwrite") \
#     .save("s3a://data/products")

# print("✅ Products written to Delta Lake")

# spark.stop()
# print("✅ Pipeline completed successfully")

# from delta.tables import DeltaTable

# print("🚀 Starting customers MERGE (upsert)")

# customers_path = "s3a://data/warehouse/customers/"

# # Load base customers
# customers_df = spark.read.option("header", "true") \
#     .csv("/app/data/customers.csv")

# customers_df.write.format("delta") \
#     .mode("overwrite") \
#     .save(customers_path)

# print("✅ Customers Delta table created")

# # Load updates
# updates_df = spark.read.option("header", "true") \
#     .csv("/app/data/customers_updates.csv")

# # Perform MERGE (Upsert)
# delta_customers = DeltaTable.forPath(spark, customers_path)

# delta_customers.alias("t") \
#     .merge(
#         updates_df.alias("s"),
#         "t.customer_id = s.customer_id"
#     ) \
#     .whenMatchedUpdate(set={
#         "email": "s.email",
#         "last_updated_date": "s.last_updated_date"
#     }) \
#     .whenNotMatchedInsert(values={
#         "customer_id": "s.customer_id",
#         "name": "s.name",
#         "email": "s.email",
#         "last_updated_date": "s.last_updated_date"
#     }) \
#     .execute()

# print("✅ MERGE completed successfully")

# print("🔹 STEP 10: Delta Time Travel")

# customers_path = "s3a://data/warehouse/customers/"

# # Latest version (after MERGE)
# print("👉 Latest version (after MERGE)")
# latest_df = spark.read.format("delta").load(customers_path)
# latest_df.select("customer_id", "email").show(truncate=False)

# # Version 0 (before MERGE)
# print("👉 Version 0 (before MERGE)")
# old_df = spark.read.format("delta") \
#     .option("versionAsOf", 0) \
#     .load(customers_path)

# old_df.select("customer_id", "email").show(truncate=False)

# print("✅ Time travel query completed successfully")

# print("🚀 Starting OPTIMIZE with Z-ORDER on products table")

# spark.sql("""
# OPTIMIZE delta.`s3a://data/warehouse/products/`
# ZORDER BY (product_id)
# """)

# print("✅ OPTIMIZE with Z-ORDER completed successfully")

# print("🚀 Starting VACUUM on customers table")

# # Disable retention safety (required for RETAIN 0 HOURS)
# spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

# # Run VACUUM
# spark.sql("""
# VACUUM delta.`s3a://data/warehouse/customers/` RETAIN 0 HOURS
# """)

# print("✅ VACUUM completed successfully")
# customers_df.write.format("delta") \
#     .mode("overwrite") \
#     .save("s3a://data/warehouse/customers")

from pyspark.sql import SparkSession
from delta.tables import DeltaTable
from pyspark.sql.functions import col, lit
import boto3

# ---------------- Spark Session ----------------
spark = SparkSession.builder \
    .appName("EcommerceLakehouse") \
    .getOrCreate()

print("✅ Spark session started")

# ---------------- Create MinIO bucket ----------------
s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin",
)

try:
    s3.create_bucket(Bucket="data")
    print("✅ Bucket 'data' created")
except:
    print("ℹ️ Bucket 'data' already exists")

# =====================================================
# STEP 8: PRODUCTS TABLE
# =====================================================
print("🚀 Writing products Delta table")

products = [
    (1, "Laptop", "Electronics"),
    (2, "Shoes", "Fashion"),
]

df_products = spark.createDataFrame(
    products, ["product_id", "name", "category"]
)

df_products.write.format("delta") \
    .mode("overwrite") \
    .save("s3a://data/warehouse/products")

print("✅ Products written")

# =====================================================
# STEP 9: CUSTOMERS + MERGE (UPSERT)
# =====================================================
print("🚀 Writing customers Delta table")

customers = [
    (1, "Alice", "alice@mail.com", "2025-01-01"),
    (2, "Bob", "bob@mail.com", "2025-01-01"),
]

df_customers = spark.createDataFrame(
    customers,
    ["customer_id", "name", "email", "last_updated_date"]
)

df_customers.write.format("delta") \
    .mode("overwrite") \
    .save("s3a://data/warehouse/customers")

updates = [
    (1, "alice_new@mail.com", "2025-01-25"),
    (3, "charlie@mail.com", "2025-01-25"),
]

df_updates = spark.createDataFrame(
    updates,
    ["customer_id", "email", "last_updated_date"]
)

customers_delta = DeltaTable.forPath(
    spark, "s3a://data/warehouse/customers"
)

customers_delta.alias("c").merge(
    df_updates.alias("u"),
    "c.customer_id = u.customer_id"
).whenMatchedUpdate(set={
    "email": col("u.email"),
    "last_updated_date": col("u.last_updated_date")
}).whenNotMatchedInsert(values={
    "customer_id": col("u.customer_id"),
    "name": lit("NEW"),
    "email": col("u.email"),
    "last_updated_date": col("u.last_updated_date")
}).execute()

print("✅ MERGE completed")

# =====================================================
# STEP 10: TIME TRAVEL
# =====================================================
print("🚀 Time travel check")

latest = spark.read.format("delta") \
    .load("s3a://data/warehouse/customers")

old = spark.read.format("delta") \
    .option("versionAsOf", 0) \
    .load("s3a://data/warehouse/customers")

latest.show()
old.show()

print("✅ Time travel verified")

# =====================================================
# STEP 11: OPTIMIZE + ZORDER
# =====================================================
print("🚀 OPTIMIZE with ZORDER")

spark.sql("""
OPTIMIZE delta.`s3a://data/warehouse/products`
ZORDER BY (product_id)
""")

print("✅ OPTIMIZE completed")

# =====================================================
# STEP 12: VACUUM
# =====================================================
print("🚀 VACUUM customers table")

spark.conf.set(
    "spark.databricks.delta.retentionDurationCheck.enabled", "false"
)

spark.sql("""
VACUUM delta.`s3a://data/warehouse/customers` RETAIN 0 HOURS
""")

print("✅ VACUUM completed")

spark.stop()
print("🎉 PIPELINE COMPLETED SUCCESSFULLY")

# -----------------------------
# STEP 0: Create MinIO bucket
# -----------------------------
import boto3

s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin"
)

if "data" not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
    s3.create_bucket(Bucket="data")
    print("✅ MinIO bucket 'data' created")
else:
    print("ℹ️ MinIO bucket 'data' already exists")

# -----------------------------
# STEP 1+: Run Spark jobs
# -----------------------------
import subprocess

subprocess.run(["spark-submit", "/app/products_batch.py"], check=True)
subprocess.run(["spark-submit", "/app/products_constraint_test.py"], check=True)
subprocess.run(["spark-submit", "/app/customers_merge.py"], check=True)
subprocess.run(["spark-submit", "/app/sales_stream.py"], check=True)
subprocess.run(["spark-submit", "/app/products_optimize.py"], check=True)
subprocess.run(["spark-submit", "/app/customers_vacuum.py"], check=True)

print("🎉 Full pipeline completed successfully")
