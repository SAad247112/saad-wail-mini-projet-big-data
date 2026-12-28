"""
Bronze batch : lit l'historique CSV et l'écrit en Delta Lake (couche Bronze).
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit

spark = (
    SparkSession.builder
    .appName("BronzeBatch")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/opt/spark-data/raw/transactions_history.csv")
)

df_bronze = (
    df.withColumn("ingestion_ts", current_timestamp())
      .withColumn("source", lit("batch_csv"))
)

df_bronze.write.format("delta").mode("overwrite").save("/opt/spark-data/bronze/transactions_batch")

print(f"✅ Bronze batch écrit : {df_bronze.count()} lignes")
spark.stop()