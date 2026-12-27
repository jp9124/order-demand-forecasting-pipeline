"""Unit tests for ETL transformation helpers and Redis cache key formatting."""

import unittest

from src.config import METADATA_COLUMNS, prediction_cache_key
from src.etl.transformations import build_stack_expression, get_category_columns


class TestTransformations(unittest.TestCase):
    def test_get_category_columns_excludes_all_metadata(self):
        columns = [
            "order_id",
            "order_dow",
            "order_hour_of_day",
            "days_since_prior_order",
            "fresh fruits",
            "yogurt",
            "bakery desserts",
        ]
        result = get_category_columns(columns)
        self.assertEqual(result, ["fresh fruits", "yogurt", "bakery desserts"])
        for meta in METADATA_COLUMNS:
            self.assertNotIn(meta, result)

    def test_build_stack_expression_formats_pairs(self):
        expr = build_stack_expression(["fresh fruits", "yogurt"])
        self.assertEqual(
            expr,
            "stack(2, 'fresh fruits', `fresh fruits`, 'yogurt', `yogurt`) AS (category, items)",
        )

    def test_build_stack_expression_raises_on_empty_categories(self):
        with self.assertRaises(ValueError):
            build_stack_expression([])

    def test_prediction_cache_key_normalizes_category(self):
        key = prediction_cache_key(2, 14, "  Bakery Desserts ")
        self.assertEqual(key, "pred:demand:2:14:bakery desserts")


if __name__ == "__main__":
    unittest.main()
