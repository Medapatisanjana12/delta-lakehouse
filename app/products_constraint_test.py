from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ConstraintTest")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

try:
    spark.sql("""
        INSERT INTO delta.`s3a://data/warehouse/products`
        VALUES (999, 'Bad Product', 'Test', -10, 5)
    """)
    print("❌ ERROR: Constraint was NOT enforced")
except Exception as e:
    print("✅ Constraint violation caught as expected")

spark.stop()
