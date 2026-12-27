"""Full-refresh PySpark ETL job for aggregating raw grocery orders."""

import logging
from pyspark.sql import SparkSession

from src.config import PipelineConfig
from src.etl.transformations import unpivot_and_aggregate

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("full_aggregation")


def run_full_aggregation(config: PipelineConfig) -> None:
    spark = SparkSession.builder.appName("OrderDemandFullAggregation").getOrCreate()
    try:
        input_glob = f"{config.raw_data_dir.rstrip('/')}/*/*.csv"
        logger.info("Reading raw order partitions from %s", input_glob)
        raw_df = spark.read.csv(input_glob, header=True, inferSchema=True)

        agg_df = unpivot_and_aggregate(raw_df)

        logger.info("Writing aggregated orders to %s", config.full_processed_path)
        agg_df.write.option("header", True).mode("overwrite").csv(config.full_processed_path)
        logger.info("Full aggregation complete.")
    finally:
        spark.stop()


def main() -> None:
    run_full_aggregation(PipelineConfig())


if __name__ == "__main__":
    main()
