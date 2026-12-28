from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CheckGold")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

for name in ["gold_fraud_by_country", "gold_fraud_by_merchant", "gold_fraud_daily", "gold_card_features", "gold_fraud_cube"]:
    df = spark.read.format("delta").load(f"/opt/spark-data/gold/{name}")
    print(f"\n===== {name} ({df.count()} lignes) =====")
    df.show(5, truncate=False)

spark.stop()