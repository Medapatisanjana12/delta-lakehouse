from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

# Disable retention safety check
spark.sql("SET spark.databricks.delta.retentionDurationCheck.enabled = false")

# VACUUM customers table
spark.sql("""
VACUUM delta.`s3a://data/warehouse/customers` RETAIN 0 HOURS
""")

print("✅ VACUUM Customers table completed")

spark.stop()
