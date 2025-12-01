#pip install pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import expr, col, sum as spark_sum

def main():
    spark = SparkSession.builder.appName("FullAggregation").getOrCreate()

    # Load all raw CSV files
    df = spark.read.csv("data/raw/*/*.csv", header=True, inferSchema=True)

    # Identify category columns (everything except metadata)
    metadata_cols = ["order_id", "order_dow", "order_hour_of_day"]
    category_cols = [c for c in df.columns if c not in metadata_cols]

    # Build stack expression to unpivot
    # Example result: stack(n, 'catA', catA, 'catB', catB, ...)
    stack_expr = "stack({0}, {1}) as (category, items)".format(
        len(category_cols),
        ",".join([f"'{c}', `{c}`" for c in category_cols])
    )

    melted = df.select(
        *metadata_cols,
        expr(stack_expr)
    )

    # Group and aggregate item counts
    results = (melted
        .groupBy("order_dow", "order_hour_of_day", "category")
        .agg(spark_sum("items").alias("items_count"))
    )

    # Save output (Spark may write multiple part files)
    results.write.csv("data/processed/orders.csv", header=True, mode="overwrite")

    spark.stop()

if __name__ == "__main__":
    main()
