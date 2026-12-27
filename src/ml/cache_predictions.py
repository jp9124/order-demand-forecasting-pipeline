"""Batch-precompute demand predictions for the full (dow, hour, category) grid into Redis."""

from __future__ import annotations

import logging
from datetime import datetime, timezone

import redis
from pyspark.ml import PipelineModel
from pyspark.sql import Row, SparkSession

from src.config import PipelineConfig, prediction_cache_key

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("cache_predictions")


def cache_all_predictions(config: PipelineConfig) -> int:
    """Compute predictions for all 7 x 24 x N_categories combinations and store in Redis."""
    spark = SparkSession.builder.appName("OrderDemandCachePredictions").getOrCreate()
    try:
        logger.info("Loading PipelineModel from %s", config.model_path)
        model = PipelineModel.load(config.model_path)

        logger.info("Reading distinct categories from %s", config.incremental_processed_path)
        df = spark.read.csv(config.incremental_processed_path, header=True, inferSchema=True)
        categories = sorted(row["category"] for row in df.select("category").distinct().collect() if row["category"])

        grid_rows = [
            Row(day_of_week=dow, hour_of_day=hour, category=cat)
            for dow in range(7)
            for hour in range(24)
            for cat in categories
        ]
        logger.info(
            "Running batch inference over %d combinations (%d categories x 7 days x 24 hours)",
            len(grid_rows),
            len(categories),
        )

        input_df = spark.createDataFrame(grid_rows)
        predictions = (
            model.transform(input_df)
            .select("day_of_week", "hour_of_day", "category", "prediction")
            .collect()
        )

        redis_client = redis.Redis(
            host=config.redis_host,
            port=config.redis_port,
            decode_responses=True,
        )
        pipe = redis_client.pipeline(transaction=False)

        for row in predictions:
            key = prediction_cache_key(
                row["day_of_week"],
                row["hour_of_day"],
                row["category"],
                prefix=config.redis_prediction_prefix,
            )
            pipe.set(key, f"{max(0.0, float(row['prediction'])):.4f}")

        pipe.set(f"{config.redis_prediction_prefix}:meta:count", len(predictions))
        pipe.set(
            f"{config.redis_prediction_prefix}:meta:updated_at",
            datetime.now(timezone.utc).isoformat(),
        )
        pipe.execute()

        logger.info("Cached %d predictions in Redis (%s:%d).", len(predictions), config.redis_host, config.redis_port)
        return len(predictions)
    finally:
        spark.stop()


def main() -> None:
    cache_all_predictions(PipelineConfig())


if __name__ == "__main__":
    main()
