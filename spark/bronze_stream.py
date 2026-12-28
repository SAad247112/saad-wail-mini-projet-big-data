"""
Bronze stream : lit Kafka 'transactions' et écrit en Delta Lake (Bronze).
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, col, from_json, lit
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)

spark = (
    SparkSession.builder
    .appName("BronzeStream")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("client_id", StringType()),
    StructField("card_id", StringType()),
    StructField("card_type", StringType()),
    StructField("merchant", StringType()),
    StructField("country", StringType()),
    StructField("amount", DoubleType()),
    StructField("timestamp", StringType()),
    StructField("is_fraud", IntegerType()),
])

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "transactions")
    .option("startingOffsets", "earliest")
    .load()
)

parsed = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
       .select("data.*")
       .withColumn("ingestion_ts", current_timestamp())
       .withColumn("source", lit("kafka_stream"))
)

query = (
    parsed.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "/opt/spark-data/bronze/_checkpoints/transactions_stream")
    .start("/opt/spark-data/bronze/transactions_stream")
)

query.awaitTermination()