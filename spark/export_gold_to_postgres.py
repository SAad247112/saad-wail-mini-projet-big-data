from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ExportGoldToPostgres")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

PG_URL = "jdbc:postgresql://postgres:5432/fraud_db"
PG_PROPS = {"user": "fraud", "password": "fraud", "driver": "org.postgresql.Driver"}

for t in ["gold_fraud_by_country", "gold_fraud_by_merchant", "gold_fraud_daily", "gold_card_features", "gold_fraud_cube"]:
    df = spark.read.format("delta").load(f"/opt/spark-data/gold/{t}")
    df.write.jdbc(url=PG_URL, table=f"public.{t}", mode="overwrite", properties=PG_PROPS)
    print(f"Exporte -> {t} ({df.count()} lignes)")

spark.stop()