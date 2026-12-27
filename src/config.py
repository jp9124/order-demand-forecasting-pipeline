"""Centralized configuration for ETL, ML training, caching, and API serving."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class PipelineConfig:
    """Environment-backed paths and service connection settings."""

    # Data paths
    sample_data_path: str = os.getenv("SAMPLE_DATA_PATH", "/opt/data/sample/orders.csv")
    raw_data_dir: str = os.getenv("RAW_DATA_DIR", "/opt/data/raw")
    full_processed_path: str = os.getenv("FULL_PROCESSED_PATH", "/opt/data/processed/orders_agg")
    incremental_raw_dir: str = os.getenv("INCREMENTAL_RAW_DIR", "/opt/data/incremental/raw")
    incremental_processed_path: str = os.getenv(
        "INCREMENTAL_PROCESSED_PATH", "/opt/data/incremental/processed/orders_agg"
    )

    # Model & metrics artifacts
    model_path: str = os.getenv("MODEL_PATH", "/opt/data/models/order_demand_model")
    metrics_path: str = os.getenv("METRICS_PATH", "/opt/data/metrics/evaluation.json")

    # Redis settings
    redis_host: str = os.getenv("REDIS_HOST", "redis")
    redis_port: int = int(os.getenv("REDIS_PORT", "6379"))
    redis_watermark_key: str = os.getenv("REDIS_WATERMARK_KEY", "orders:last_processed_day")
    redis_prediction_prefix: str = os.getenv("REDIS_PREDICTION_PREFIX", "pred:demand")


METADATA_COLUMNS = (
    "order_id",
    "order_dow",
    "order_hour_of_day",
    "days_since_prior_order",
)


def prediction_cache_key(day_of_week: int, hour_of_day: int, category: str, prefix: str = "pred:demand") -> str:
    """Build a deterministic Redis key for a (day_of_week, hour_of_day, category) prediction."""
    normalized_category = category.strip().lower()
    return f"{prefix}:{int(day_of_week)}:{int(hour_of_day)}:{normalized_category}"
