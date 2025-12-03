import os
import redis
from pyspark.sql import SparkSession
from pyspark.sql.functions import expr, sum as spark_sum

RAW_PATH = "/opt/data/incremental/raw/"
PROCESSED_PATH = "/opt/data/incremental/processed/orders.csv"
REDIS_KEY = "orders:last_processed_day"

def main():
    spark = SparkSession.builder.appName("IncrementalAggregation").getOrCreate()

    # Connect to Redis
    r = redis.Redis(host="redis", port=6379, decode_responses=True)

    # Load last processed day (or default to -1)
    last_processed = r.get(REDIS_KEY)
    last_processed = int(last_processed) if last_processed else -1

    print(f"Last processed day: {last_processed}")

    # Detect raw folders
    raw_days = sorted([int(d) for d in os.listdir(RAW_PATH) if d.isdigit()])
    new_days = [d for d in raw_days if d > last_processed]

    if not new_days:
        print("No new data. Exiting.")
        return

    print(f"New days to process: {new_days}")

    # Build input paths
    paths = [f"{RAW_PATH}{day}/*.csv" for day in new_days]

    # Load CSV files
    df = spark.read.csv(paths, header=True, inferSchema=True)

    # Identify metadata + categories
    metadata_cols = ["order_id", "order_dow", "order_hour_of_day"]
    category_cols = [c for c in df.columns if c not in metadata_cols]

    # Unpivot
    stack_expr = f"stack({len(category_cols)}, " + \
        ",".join([f"'{c}', `{c}`" for c in category_cols]) + ") AS (category, items)"

    melted = df.select(
        *metadata_cols,
        expr(stack_expr)
    )

    # Aggregate
    agg = (melted
           .groupBy("order_dow", "order_hour_of_day", "category")
           .agg(spark_sum("items").alias("items_count"))
    )

    # Append to output
    (agg.write
        .option("header", True)
        .mode("append")
        .csv(PROCESSED_PATH))

    # Update Redis
    r.set(REDIS_KEY, max(new_days))
    print(f"Updated Redis: last processed day = {max(new_days)}")

    spark.stop()

if __name__ == "__main__":
    main()
