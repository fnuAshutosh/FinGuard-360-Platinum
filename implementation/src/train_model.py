"""
train_model.py
--------------
Train a RandomForest fraud-detection pipeline on synthetic data and
persist it to MinIO s3a://data/models/rf_model_v1.

Run AFTER setup_static_data.py, BEFORE streaming_etl.py.

Usage:
    python implementation/src/train_model.py
"""
import sys
import os
import random
sys.path.insert(0, os.path.dirname(__file__))

from spark_utils import build_spark
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql.types import StructType, StructField, DoubleType, IntegerType


MODEL_PATH = "s3a://data/models/rf_model_v1"
N_ROWS     = 10_000
FRAUD_RATE = 0.05
SEED       = 42


def generate_rows(n: int) -> list[tuple]:
    """Synthetic dataset with strong signal: fraud → high amount + high risk."""
    random.seed(SEED)
    rows = []
    for _ in range(n):
        fraud = 1 if random.random() < FRAUD_RATE else 0
        if fraud:
            amount     = random.uniform(500.0, 5000.0)
            risk_score = random.uniform(6.0, 10.0)
        else:
            amount     = random.uniform(5.0, 300.0)
            risk_score = random.uniform(0.0, 5.0)
        is_high_risk = 1 if risk_score >= 8.0 else 0
        rows.append((amount, risk_score, is_high_risk, fraud))
    return rows


def main():
    spark = build_spark("FinGuard_Model_Training", master="local[1]")
    print("✓ SparkSession ready.")

    schema = StructType([
        StructField("amount",       DoubleType(),  True),
        StructField("risk_score",   DoubleType(),  True),
        StructField("is_high_risk", IntegerType(), True),
        StructField("is_fraud",     IntegerType(), True),
    ])

    print(f"Generating {N_ROWS:,} synthetic rows ({int(FRAUD_RATE*100)}% fraud)…")
    df = spark.createDataFrame(generate_rows(N_ROWS), schema)
    train_df, test_df = df.randomSplit([0.8, 0.2], seed=SEED)

    # -----------------------------------------------------------------------
    # Feature Engineering + RandomForest Pipeline
    # -----------------------------------------------------------------------
    assembler = VectorAssembler(
        inputCols=["amount", "risk_score", "is_high_risk"],
        outputCol="features",
    )
    rf = RandomForestClassifier(
        labelCol="is_fraud",
        featuresCol="features",
        numTrees=10, # Reduced for faster demo startup
        maxDepth=5,
        seed=SEED,
    )
    pipeline = Pipeline(stages=[assembler, rf])

    print("Training RandomForest (50 trees × depth 6)…")
    model = pipeline.fit(train_df)

    # -----------------------------------------------------------------------
    # Evaluation on held-out 20%
    # -----------------------------------------------------------------------
    evaluator = BinaryClassificationEvaluator(labelCol="is_fraud", metricName="areaUnderROC")
    preds     = model.transform(test_df)
    auc       = evaluator.evaluate(preds)
    print(f"Test AUC-ROC: {auc:.4f}")

    print(f"Saving model → {MODEL_PATH}")
    model.write().overwrite().save(MODEL_PATH)
    print("✓ Model saved. Launch streaming_etl.py next.")


if __name__ == "__main__":
    main()
