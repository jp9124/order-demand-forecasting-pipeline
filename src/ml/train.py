"""Train, evaluate, and select the best Spark MLlib demand forecasting model."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import SQLTransformer, StringIndexer, VectorAssembler
from pyspark.ml.regression import (
    DecisionTreeRegressor,
    GBTRegressor,
    RandomForestRegressor,
)
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, lit

from src.config import PipelineConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ml_train")

CYCLICAL_FEATURE_SQL = """
SELECT
    *,
    SIN(2 * PI() * hour_of_day / 24.0) AS hour_sin,
    COS(2 * PI() * hour_of_day / 24.0) AS hour_cos,
    SIN(2 * PI() * day_of_week / 7.0) AS dow_sin,
    COS(2 * PI() * day_of_week / 7.0) AS dow_cos
FROM __THIS__
"""


def evaluate_predictions(predictions_df, label_col: str = "total_count") -> dict[str, float]:
    """Compute RMSE, MAE, and R² on a predictions DataFrame."""
    metrics = {}
    for metric_name in ("rmse", "mae", "r2"):
        evaluator = RegressionEvaluator(
            labelCol=label_col,
            predictionCol="prediction",
            metricName=metric_name,
        )
        metrics[metric_name] = round(float(evaluator.evaluate(predictions_df)), 4)
    return metrics


def build_feature_stages() -> list:
    """Create reusable feature-engineering stages serialized inside the PipelineModel."""
    cyclical = SQLTransformer(statement=CYCLICAL_FEATURE_SQL)
    indexer = StringIndexer(
        inputCol="category",
        outputCol="category_index",
        handleInvalid="keep",
    )
    assembler = VectorAssembler(
        inputCols=[
            "day_of_week",
            "hour_of_day",
            "hour_sin",
            "hour_cos",
            "dow_sin",
            "dow_cos",
            "category_index",
        ],
        outputCol="features",
    )
    return [cyclical, indexer, assembler]


def get_candidate_models(seed: int = 42) -> dict[str, object]:
    """Return candidate Spark MLlib regressors to benchmark."""
    return {
        "decision_tree": DecisionTreeRegressor(
            featuresCol="features",
            labelCol="total_count",
            maxBins=512,
            maxDepth=10,
            seed=seed,
        ),
        "random_forest": RandomForestRegressor(
            featuresCol="features",
            labelCol="total_count",
            numTrees=40,
            maxBins=512,
            maxDepth=10,
            seed=seed,
        ),
        "gbt": GBTRegressor(
            featuresCol="features",
            labelCol="total_count",
            maxIter=40,
            maxBins=512,
            maxDepth=6,
            seed=seed,
        ),
    }


def train_and_evaluate(config: PipelineConfig, test_fraction: float = 0.2, seed: int = 42) -> dict:
    """Train candidate models, log test metrics, and persist the best PipelineModel."""
    spark = SparkSession.builder.appName("OrderDemandModelTraining").getOrCreate()
    try:
        logger.info("Loading aggregated data from %s", config.incremental_processed_path)
        df = spark.read.csv(config.incremental_processed_path, header=True, inferSchema=True)

        df = (
            df.withColumnRenamed("order_dow", "day_of_week")
            .withColumnRenamed("order_hour_of_day", "hour_of_day")
            .withColumnRenamed("items_count", "total_count")
            .dropna(subset=["day_of_week", "hour_of_day", "category", "total_count"])
        )

        train_df, test_df = df.randomSplit([1.0 - test_fraction, test_fraction], seed=seed)
        train_df.cache()
        test_df.cache()

        train_count = train_df.count()
        test_count = test_df.count()
        logger.info("Dataset split: %d train rows, %d test rows", train_count, test_count)

        # 1. Evaluate naive mean baseline
        mean_val = float(train_df.select(avg("total_count")).first()[0])
        baseline_preds = test_df.withColumn("prediction", lit(mean_val))
        results: dict[str, dict[str, float]] = {
            "mean_baseline": evaluate_predictions(baseline_preds)
        }
        logger.info("mean_baseline metrics: %s", results["mean_baseline"])

        # 2. Train & evaluate candidate MLlib models
        best_model_name = None
        best_model = None
        best_rmse = float("inf")

        for name, regressor in get_candidate_models(seed=seed).items():
            logger.info("Training candidate model: %s", name)
            pipeline = Pipeline(stages=[*build_feature_stages(), regressor])
            fitted = pipeline.fit(train_df)
            preds = fitted.transform(test_df)
            metrics = evaluate_predictions(preds)
            results[name] = metrics
            logger.info("%s metrics: %s", name, metrics)

            if metrics["rmse"] < best_rmse:
                best_rmse = metrics["rmse"]
                best_model_name = name
                best_model = fitted

        assert best_model is not None and best_model_name is not None

        logger.info("Selected best model: %s (test RMSE=%.4f)", best_model_name, best_rmse)
        os.makedirs(os.path.dirname(config.model_path), exist_ok=True)
        best_model.write().overwrite().save(config.model_path)
        logger.info("Saved best PipelineModel to %s", config.model_path)

        report = {
            "trained_at_utc": datetime.now(timezone.utc).isoformat(),
            "train_rows": train_count,
            "test_rows": test_count,
            "selected_model": best_model_name,
            "models": results,
        }

        os.makedirs(os.path.dirname(config.metrics_path), exist_ok=True)
        with open(config.metrics_path, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        logger.info("Wrote evaluation metrics to %s", config.metrics_path)

        return report
    finally:
        spark.stop()


def main() -> None:
    train_and_evaluate(PipelineConfig())


if __name__ == "__main__":
    main()
