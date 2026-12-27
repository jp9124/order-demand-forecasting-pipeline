"""FastAPI application serving precomputed order demand forecasts from Redis."""

from __future__ import annotations

import json
import os
import time
from typing import Any, Optional

import redis
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

from src.config import PipelineConfig, prediction_cache_key


class PredictionResponse(BaseModel):
    day_of_week: int
    hour_of_day: int
    category: str
    predicted_items: float
    source: str
    latency_ms: float


class HealthResponse(BaseModel):
    status: str
    redis_connected: bool
    cached_predictions: Optional[int] = None
    cache_updated_at: Optional[str] = None


def create_app(
    config: Optional[PipelineConfig] = None,
    redis_client: Optional[Any] = None,
) -> FastAPI:
    """Create and configure the FastAPI prediction service."""
    cfg = config or PipelineConfig()
    client = redis_client or redis.Redis(
        host=cfg.redis_host,
        port=cfg.redis_port,
        decode_responses=True,
    )

    app = FastAPI(
        title="Order Demand Forecasting API",
        description="Low-latency grocery category demand forecasts backed by Spark MLlib and Redis.",
        version="1.0.0",
    )

    @app.get("/health", response_model=HealthResponse)
    def health() -> HealthResponse:
        try:
            client.ping()
            count_raw = client.get(f"{cfg.redis_prediction_prefix}:meta:count")
            updated_at = client.get(f"{cfg.redis_prediction_prefix}:meta:updated_at")
            return HealthResponse(
                status="ok",
                redis_connected=True,
                cached_predictions=int(count_raw) if count_raw is not None else 0,
                cache_updated_at=updated_at,
            )
        except Exception:
            return HealthResponse(status="degraded", redis_connected=False)

    @app.get("/predict", response_model=PredictionResponse)
    def predict(
        day_of_week: int = Query(..., ge=0, le=6, description="Day of week (0=Sunday .. 6=Saturday)"),
        hour_of_day: int = Query(..., ge=0, le=23, description="Hour of day (0..23)"),
        category: str = Query(..., min_length=1, description="Product category name"),
    ) -> PredictionResponse:
        key = prediction_cache_key(
            day_of_week, hour_of_day, category, prefix=cfg.redis_prediction_prefix
        )
        start = time.perf_counter()
        raw_value = client.get(key)
        latency_ms = round((time.perf_counter() - start) * 1000.0, 3)

        if raw_value is None:
            raise HTTPException(
                status_code=404,
                detail=f"No cached prediction found for day={day_of_week}, hour={hour_of_day}, category='{category}'.",
            )

        return PredictionResponse(
            day_of_week=day_of_week,
            hour_of_day=hour_of_day,
            category=category.strip().lower(),
            predicted_items=round(float(raw_value), 2),
            source="redis_cache",
            latency_ms=latency_ms,
        )

    @app.get("/metrics")
    def metrics() -> dict[str, Any]:
        if not os.path.exists(cfg.metrics_path):
            raise HTTPException(
                status_code=404,
                detail="Evaluation metrics not found. Run the training pipeline first.",
            )
        with open(cfg.metrics_path, "r", encoding="utf-8") as f:
            return json.load(f)

    return app


app = create_app()
