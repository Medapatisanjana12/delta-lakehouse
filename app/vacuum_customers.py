from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("VacuumCustomers")
    .getOrCreate()
)

# Disable retention safety
spark.conf.set(
    "spark.databricks.delta.retentionDurationCheck.enabled", "false"
)

spark.sql("""
VACUUM delta.`s3a://data/warehouse/customers/` RETAIN 0 HOURS
""")

print("✅ VACUUM completed successfully")

spark.stop()
