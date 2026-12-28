"""
Silver batch : nettoie, type, déduplique l'historique Bronze → Silver Delta.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, current_timestamp, trim, upper, when
)

spark = (
    SparkSession.builder
    .appName("SilverBatch")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

df = spark.read.format("delta").load("/opt/spark-data/bronze/transactions_batch")

df_silver = (
    df
    # typage
    .withColumn("amount", col("amount").cast("double"))
    .withColumn("is_fraud", col("is_fraud").cast("int"))
    .withColumn("timestamp", to_timestamp(col("timestamp")))
    # normalisation
    .withColumn("country", upper(trim(col("country"))))
    .withColumn("card_type", upper(trim(col("card_type"))))
    .withColumn("merchant", trim(col("merchant")))
    # filtrage des lignes invalides
    .filter(col("transaction_id").isNotNull())
    .filter(col("amount") > 0)
    .filter(col("is_fraud").isin(0, 1))
    .filter(col("country").isNotNull() & (col("country") != ""))
    # déduplication
    .dropDuplicates(["transaction_id"])
    # horodatage de traitement
    .withColumn("processing_ts", current_timestamp())
)

df_silver.write.format("delta").mode("overwrite").save("/opt/spark-data/silver/transactions_batch")

print(f"✅ Silver batch écrit : {df_silver.count()} lignes")
spark.stop()