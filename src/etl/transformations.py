"""Shared PySpark transformation logic for order demand aggregation."""

from typing import Iterable, Sequence

from src.config import METADATA_COLUMNS


def get_category_columns(
    columns: Iterable[str], metadata_cols: Sequence[str] = METADATA_COLUMNS
) -> list[str]:
    """Return product category columns by excluding order-level metadata columns."""
    metadata_set = set(metadata_cols)
    return [col_name for col_name in columns if col_name not in metadata_set]


def build_stack_expression(category_cols: Sequence[str]) -> str:
    """Build a Spark SQL `stack(...)` expression to unpivot wide category columns."""
    if not category_cols:
        raise ValueError("At least one category column is required to build a stack expression.")
    pairs = ", ".join(f"'{col_name}', `{col_name}`" for col_name in category_cols)
    return f"stack({len(category_cols)}, {pairs}) AS (category, items)"


def unpivot_and_aggregate(df):
    """Unpivot wide order-level category counts and aggregate by (dow, hour, category).

    Returns a Spark DataFrame with columns:
        - order_dow
        - order_hour_of_day
        - category
        - items_count
    """
    from pyspark.sql.functions import expr, sum as spark_sum

    category_cols = get_category_columns(df.columns)
    stack_expr = build_stack_expression(category_cols)

    melted = df.select(
        "order_id",
        "order_dow",
        "order_hour_of_day",
        expr(stack_expr),
    )

    return melted.groupBy("order_dow", "order_hour_of_day", "category").agg(
        spark_sum("items").alias("items_count")
    )
