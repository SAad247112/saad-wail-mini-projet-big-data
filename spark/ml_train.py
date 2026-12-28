"""
Entraîne un modèle de détection de fraude avec Spark MLlib.
- Lit Silver batch
- Feature engineering (montant, heure, pays, type de carte, marchand)
- Split train/test
- RandomForestClassifier
- Évaluation (AUC, accuracy, precision, recall, F1)
- Log dans MLflow via API REST
"""
import json
import time
import urllib.request
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, when
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler, OneHotEncoder
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator

MLFLOW_URL = "http://host.docker.internal:5000"

spark = (
    SparkSession.builder
    .appName("MLTrainFraud")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

# 1. Lire Silver (échantillon 25%)
df = (
    spark.read.format("delta").load("/opt/spark-data/silver/transactions_batch")
    .sample(fraction=0.25, seed=42)
    .select("amount", "country", "card_type", "merchant", "timestamp", "is_fraud")
    .dropna()
)

# 2. Feature engineering
df = (
    df.withColumn("hour", hour(col("timestamp")))
      .withColumn("is_night", when((col("hour") >= 22) | (col("hour") <= 5), 1).otherwise(0))
      .withColumn("amount_log", col("amount"))
)

# 3. Indexation + one-hot
indexers = [
    StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep")
    for c in ["country", "card_type", "merchant"]
]
encoders = [
    OneHotEncoder(inputCol=c + "_idx", outputCol=c + "_ohe")
    for c in ["country", "card_type", "merchant"]
]

assembler = VectorAssembler(
    inputCols=["amount", "amount_log", "hour", "is_night",
               "country_ohe", "card_type_ohe", "merchant_ohe"],
    outputCol="features"
)

rf = RandomForestClassifier(
    labelCol="is_fraud",
    featuresCol="features",
    numTrees=50,
    maxDepth=8,
    seed=42,
)

pipeline = Pipeline(stages=indexers + encoders + [assembler, rf])

# 4. Split
train, test = df.randomSplit([0.8, 0.2], seed=42)

# 5. Entraînement
model = pipeline.fit(train)

# 6. Évaluation
preds = model.transform(test)
auc = BinaryClassificationEvaluator(labelCol="is_fraud", metricName="areaUnderROC").evaluate(preds)
acc = MulticlassClassificationEvaluator(labelCol="is_fraud", metricName="accuracy").evaluate(preds)
f1 = MulticlassClassificationEvaluator(labelCol="is_fraud", metricName="f1").evaluate(preds)
precision = MulticlassClassificationEvaluator(labelCol="is_fraud", metricName="weightedPrecision").evaluate(preds)
recall = MulticlassClassificationEvaluator(labelCol="is_fraud", metricName="weightedRecall").evaluate(preds)

metrics = {
    "auc": round(auc, 4),
    "accuracy": round(acc, 4),
    "f1": round(f1, 4),
    "precision": round(precision, 4),
    "recall": round(recall, 4),
}
print("METRICS =", json.dumps(metrics))

# 7. Sauvegarde du modèle
model.write().overwrite().save("/opt/spark-data/gold/fraud_rf_model")

# 8. Log MLflow (API REST)
try:
    req = urllib.request.Request(
        f"{MLFLOW_URL}/api/2.0/mlflow/runs/create",
        data=json.dumps({
            "experiment_id": "0",
            "start_time": int(time.time() * 1000),
            "tags": [{"key": "mlflow.runName", "value": "fraud_rf_baseline"}],
        }).encode(),
        headers={"Content-Type": "application/json"},
    )
    resp = json.loads(urllib.request.urlopen(req).read())
    run_id = resp["run"]["info"]["run_id"]

    for k, v in metrics.items():
        req = urllib.request.Request(
            f"{MLFLOW_URL}/api/2.0/mlflow/runs/log-metric",
            data=json.dumps({"run_id": run_id, "key": k, "value": v, "timestamp": int(time.time() * 1000)}).encode(),
            headers={"Content-Type": "application/json"},
        )
        urllib.request.urlopen(req)

    for k, v in [("numTrees", "50"), ("maxDepth", "8"), ("sample_fraction", "0.25")]:
        req = urllib.request.Request(
            f"{MLFLOW_URL}/api/2.0/mlflow/runs/log-parameter",
            data=json.dumps({"run_id": run_id, "key": k, "value": v}).encode(),
            headers={"Content-Type": "application/json"},
        )
        urllib.request.urlopen(req)

    print(f"MLflow run logged: {run_id}")
except Exception as e:
    print(f"MLflow logging skipped: {e}")

spark.stop()