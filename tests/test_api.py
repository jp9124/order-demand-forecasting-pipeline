"""Unit tests for the FastAPI prediction serving endpoints (using an in-memory Redis mock)."""

import json
import tempfile
import unittest
from pathlib import Path

try:
    from fastapi.testclient import TestClient
    from src.api.app import create_app
    from src.config import PipelineConfig

    HAS_FASTAPI = True
except ImportError:
    HAS_FASTAPI = False


class FakeRedis:
    """Minimal in-memory Redis stub for API unit tests."""

    def __init__(self, store=None):
        self.store = dict(store or {})

    def ping(self):
        return True

    def get(self, key):
        return self.store.get(key)


@unittest.skipUnless(HAS_FASTAPI, "FastAPI and httpx are required to run API tests.")
class TestPredictionAPI(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        metrics_file = Path(self.tmp_dir.name) / "evaluation.json"
        metrics_file.write_text(
            json.dumps({"selected_model": "random_forest", "models": {"random_forest": {"rmse": 2.1}}}),
            encoding="utf-8",
        )
        cfg = PipelineConfig(metrics_path=str(metrics_file))
        fake_redis = FakeRedis(
            {
                "pred:demand:2:14:fresh fruits": "18.4500",
                "pred:demand:meta:count": "22512",
                "pred:demand:meta:updated_at": "2026-01-01T00:00:00+00:00",
            }
        )
        self.client = TestClient(create_app(config=cfg, redis_client=fake_redis))

    def tearDown(self):
        self.tmp_dir.cleanup()

    def test_health_endpoint(self):
        res = self.client.get("/health")
        self.assertEqual(res.status_code, 200)
        body = res.json()
        self.assertEqual(body["status"], "ok")
        self.assertTrue(body["redis_connected"])
        self.assertEqual(body["cached_predictions"], 22512)

    def test_predict_cache_hit(self):
        res = self.client.get(
            "/predict",
            params={"day_of_week": 2, "hour_of_day": 14, "category": "Fresh Fruits"},
        )
        self.assertEqual(res.status_code, 200)
        body = res.json()
        self.assertEqual(body["predicted_items"], 18.45)
        self.assertEqual(body["source"], "redis_cache")

    def test_predict_cache_miss_returns_404(self):
        res = self.client.get(
            "/predict",
            params={"day_of_week": 2, "hour_of_day": 14, "category": "unknown aisle"},
        )
        self.assertEqual(res.status_code, 404)

    def test_predict_invalid_hour_returns_422(self):
        res = self.client.get(
            "/predict",
            params={"day_of_week": 2, "hour_of_day": 99, "category": "fresh fruits"},
        )
        self.assertEqual(res.status_code, 422)

    def test_metrics_endpoint(self):
        res = self.client.get("/metrics")
        self.assertEqual(res.status_code, 200)
        self.assertEqual(res.json()["selected_model"], "random_forest")


if __name__ == "__main__":
    unittest.main()
