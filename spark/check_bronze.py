"""
Vérifie le contenu des tables Bronze (batch + stream).
"""
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CheckBronze")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

for name, path in [
    ("BATCH", "/opt/spark-data/bronze/transactions_batch"),
    ("STREAM", "/opt/spark-data/bronze/transactions_stream"),
]:
    print(f"\n===== {name} =====")
    df = spark.read.format("delta").load(path)
    print(f"Lignes : {df.count()}")
    print(f"Colonnes : {df.columns}")
    df.show(5, truncate=False)
    df.groupBy("is_fraud").count().orderBy("is_fraud").show()

spark.stop()