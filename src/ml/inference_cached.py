"""Low-latency cached prediction lookup CLI backed by Redis."""

from __future__ import annotations

import argparse
import time

import redis

from src.config import PipelineConfig, prediction_cache_key


def lookup_cached_prediction(
    day_of_week: int,
    hour_of_day: int,
    category: str,
    config: PipelineConfig,
    redis_client: redis.Redis | None = None,
) -> tuple[float | None, float]:
    """Fetch a precomputed prediction from Redis and return (prediction_or_None, elapsed_ms)."""
    client = redis_client or redis.Redis(
        host=config.redis_host,
        port=config.redis_port,
        decode_responses=True,
    )
    key = prediction_cache_key(
        day_of_week, hour_of_day, category, prefix=config.redis_prediction_prefix
    )
    start = time.perf_counter()
    raw_value = client.get(key)
    elapsed_ms = (time.perf_counter() - start) * 1000.0
    return (float(raw_value) if raw_value is not None else None), elapsed_ms


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Look up a cached demand prediction in Redis.")
    parser.add_argument("day_of_week", type=int, choices=range(7), help="Day of week (0-6).")
    parser.add_argument("hour_of_day", type=int, choices=range(24), help="Hour of day (0-23).")
    parser.add_argument("category", type=str, help="Product category name (e.g. 'bakery desserts').")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    prediction, elapsed_ms = lookup_cached_prediction(
        args.day_of_week, args.hour_of_day, args.category, PipelineConfig()
    )
    if prediction is None:
        print(f"Cache miss for ({args.day_of_week}, {args.hour_of_day}, '{args.category}') ({elapsed_ms:.2f} ms)")
    else:
        print(f"Predicted demand: {prediction:.2f} items (Redis latency: {elapsed_ms:.2f} ms)")


if __name__ == "__main__":
    main()
