"""
Exporte un échantillon de Silver batch en Parquet pour Great Expectations.
"""
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ExportSilverSample")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

df = spark.read.format("delta").load("/opt/spark-data/silver/transactions_batch").limit(50000)
df.write.mode("overwrite").parquet("/opt/spark-data/silver/_sample/silver_sample.parquet")
print(f"Sample exporte : {df.count()} lignes")
spark.stop()