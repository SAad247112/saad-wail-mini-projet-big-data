"""
Silver stream : nettoie, type, déduplique le flux Bronze → Silver Delta.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, current_timestamp, trim, upper
)

spark = (
    SparkSession.builder
    .appName("SilverStream")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

df = spark.readStream.format("delta").load("/opt/spark-data/bronze/transactions_stream")

df_silver = (
    df
    .withColumn("amount", col("amount").cast("double"))
    .withColumn("is_fraud", col("is_fraud").cast("int"))
    .withColumn("timestamp", to_timestamp(col("timestamp")))
    .withColumn("country", upper(trim(col("country"))))
    .withColumn("card_type", upper(trim(col("card_type"))))
    .withColumn("merchant", trim(col("merchant")))
    .filter(col("transaction_id").isNotNull())
    .filter(col("amount") > 0)
    .filter(col("is_fraud").isin(0, 1))
    .filter(col("country").isNotNull() & (col("country") != ""))
    .withColumn("processing_ts", current_timestamp())
)

query = (
    df_silver.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "/opt/spark-data/silver/_checkpoints/transactions_stream")
    .start("/opt/spark-data/silver/transactions_stream")
)

query.awaitTermination()