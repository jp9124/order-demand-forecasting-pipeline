"""Direct Spark MLlib inference CLI (measures cold/direct prediction latency)."""

from __future__ import annotations

import argparse
import logging
import time

from pyspark.ml import PipelineModel
from pyspark.sql import Row, SparkSession

from src.config import PipelineConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ml_inference")


def predict_direct(day_of_week: int, hour_of_day: int, category: str, config: PipelineConfig) -> tuple[float, float]:
    """Run direct inference via Spark MLlib and return (prediction, elapsed_ms)."""
    start = time.perf_counter()
    spark = SparkSession.builder.appName("OrderDemandDirectInference").getOrCreate()
    try:
        model = PipelineModel.load(config.model_path)
        input_df = spark.createDataFrame(
            [Row(day_of_week=day_of_week, hour_of_day=hour_of_day, category=category)]
        )
        prediction = float(model.transform(input_df).select("prediction").first()[0])
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        return prediction, elapsed_ms
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run direct Spark MLlib demand inference.")
    parser.add_argument("day_of_week", type=int, choices=range(7), help="Day of week (0-6).")
    parser.add_argument("hour_of_day", type=int, choices=range(24), help="Hour of day (0-23).")
    parser.add_argument("category", type=str, help="Product category name (e.g. 'bakery desserts').")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    prediction, elapsed_ms = predict_direct(
        args.day_of_week, args.hour_of_day, args.category, PipelineConfig()
    )
    print(f"Predicted demand: {prediction:.2f} items (Spark latency: {elapsed_ms:.1f} ms)")


if __name__ == "__main__":
    main()
