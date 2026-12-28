"""
Gold batch : agrégats métier + cube analytique + features ML depuis Silver batch.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum, avg, when, countDistinct, date_format, round as spark_round
)

spark = (
    SparkSession.builder
    .appName("GoldBatch")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

silver = spark.read.format("delta").load("/opt/spark-data/silver/transactions_batch")
silver.cache()

# 1) Taux de fraude par pays
gold_country = (
    silver.groupBy("country")
    .agg(
        count("*").alias("nb_transactions"),
        sum("is_fraud").alias("nb_fraudes"),
        spark_round(avg("amount"), 2).alias("montant_moyen"),
        spark_round(sum(when(col("is_fraud") == 1, col("amount")).otherwise(0)), 2).alias("montant_suspect"),
    )
    .withColumn("taux_fraude", spark_round(col("nb_fraudes") / col("nb_transactions"), 4))
)
gold_country.write.format("delta").mode("overwrite").save("/opt/spark-data/gold/gold_fraud_by_country")

# 2) Taux de fraude par marchand
gold_merchant = (
    silver.groupBy("merchant")
    .agg(
        count("*").alias("nb_transactions"),
        sum("is_fraud").alias("nb_fraudes"),
        spark_round(avg("amount"), 2).alias("montant_moyen"),
    )
    .withColumn("taux_fraude", spark_round(col("nb_fraudes") / col("nb_transactions"), 4))
)
gold_merchant.write.format("delta").mode("overwrite").save("/opt/spark-data/gold/gold_fraud_by_merchant")

# 3) Évolution quotidienne
gold_daily = (
    silver.withColumn("jour", date_format(col("timestamp"), "yyyy-MM-dd"))
    .groupBy("jour")
    .agg(
        count("*").alias("nb_transactions"),
        sum("is_fraud").alias("nb_fraudes"),
        spark_round(sum("amount"), 2).alias("montant_total"),
    )
    .withColumn("taux_fraude", spark_round(col("nb_fraudes") / col("nb_transactions"), 4))
)
gold_daily.write.format("delta").mode("overwrite").save("/opt/spark-data/gold/gold_fraud_daily")

# 4) Features par carte (pour ML)
gold_card_features = (
    silver.groupBy("card_id", "card_type")
    .agg(
        count("*").alias("nb_transactions"),
        spark_round(avg("amount"), 2).alias("montant_moyen"),
        spark_round(sum("amount"), 2).alias("montant_total"),
        countDistinct("country").alias("nb_pays_distincts"),
        countDistinct("merchant").alias("nb_marchands_distincts"),
        sum("is_fraud").alias("nb_fraudes_hist"),
    )
    .withColumn("taux_fraude_hist", spark_round(col("nb_fraudes_hist") / col("nb_transactions"), 4))
)
gold_card_features.write.format("delta").mode("overwrite").save("/opt/spark-data/gold/gold_card_features")

# 5) Cube analytique pays × marchand × card_type (rollup sur échantillon)
gold_cube = (
    silver.sample(fraction=0.1, seed=42)
    .rollup("country", "merchant", "card_type")
    .agg(
        count("*").alias("nb_transactions"),
        sum("is_fraud").alias("nb_fraudes"),
        spark_round(avg("amount"), 2).alias("montant_moyen"),
    )
    .withColumn("taux_fraude", spark_round(col("nb_fraudes") / col("nb_transactions"), 4))
)
gold_cube.write.format("delta").mode("overwrite").save("/opt/spark-data/gold/gold_fraud_cube")