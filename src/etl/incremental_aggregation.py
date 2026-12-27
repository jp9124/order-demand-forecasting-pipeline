"""Stateful incremental PySpark ETL job using a Redis watermark."""

import logging
import os
import redis
from pyspark.sql import SparkSession

from src.config import PipelineConfig
from src.etl.transformations import unpivot_and_aggregate

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("incremental_aggregation")


def detect_new_day_partitions(raw_dir: str, last_processed_day: int) -> list[int]:
    """Return sorted numeric day folders strictly greater than `last_processed_day`."""
    if not os.path.isdir(raw_dir):
        return []
    raw_days = sorted(int(entry) for entry in os.listdir(raw_dir) if entry.isdigit())
    return [day for day in raw_days if day > last_processed_day]


def run_incremental_aggregation(config: PipelineConfig) -> list[int]:
    """Process only newly arrived day partitions and advance the Redis watermark."""
    redis_client = redis.Redis(
        host=config.redis_host,
        port=config.redis_port,
        decode_responses=True,
    )

    last_processed_raw = redis_client.get(config.redis_watermark_key)
    last_processed = int(last_processed_raw) if last_processed_raw is not None else -1
    logger.info("Current Redis watermark (%s): %d", config.redis_watermark_key, last_processed)

    new_days = detect_new_day_partitions(config.incremental_raw_dir, last_processed)
    if not new_days:
        logger.info("No new day partitions found in %s. Skipping.", config.incremental_raw_dir)
        return []

    logger.info("Detected new day partitions to process: %s", new_days)

    spark = SparkSession.builder.appName("OrderDemandIncrementalAggregation").getOrCreate()
    try:
        paths = [f"{config.incremental_raw_dir.rstrip('/')}/{day}/*.csv" for day in new_days]
        raw_df = spark.read.csv(paths, header=True, inferSchema=True)
        agg_df = unpivot_and_aggregate(raw_df)

        write_mode = "overwrite" if last_processed == -1 else "append"
        logger.info(
            "Writing aggregated partitions (%s) to %s with mode=%s",
            new_days,
            config.incremental_processed_path,
            write_mode,
        )
        agg_df.write.option("header", True).mode(write_mode).csv(config.incremental_processed_path)

        new_watermark = max(new_days)
        redis_client.set(config.redis_watermark_key, new_watermark)
        logger.info("Updated Redis watermark (%s) -> %d", config.redis_watermark_key, new_watermark)
        return new_days
    finally:
        spark.stop()


def main() -> None:
    run_incremental_aggregation(PipelineConfig())


if __name__ == "__main__":
    main()
