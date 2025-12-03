import redis
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql import Row
from pyspark.ml import PipelineModel

MODEL_PATH = "/opt/data/models/order_predictor"
PROCESSED_PATH = "/opt/data/incremental/processed/orders.csv"

REDIS_HOST = "redis"
REDIS_PORT = 6379


def main():
    spark = SparkSession.builder.appName("CachePredictions").getOrCreate()

    print("Loading model...")
    model = PipelineModel.load(MODEL_PATH)

    print("Loading processed data...")
    df = spark.read.csv(PROCESSED_PATH, header=True, inferSchema=True)

    # Extract all categories seen in processed data
    categories = [row["category"] for row in df.select("category").distinct().collect()]

    # Build full grid of inputs (dow, hour, category)
    rows = []
    for dow in range(7):       # 0–6
        for hour in range(24): # 0–23
            for cat in categories:
                rows.append(Row(day_of_week=dow, hour_of_day=hour, category=cat))

    input_df = spark.createDataFrame(rows)

    print("Running model inference on full grid...")
    predictions_df = model.transform(input_df).select(
        "day_of_week", "hour_of_day", "category", "prediction"
    )

    # Convert to Redis key-value pairs
    print("Collecting predictions...")
    results = predictions_df.collect()

    print("Connecting to Redis...")
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    print("Storing predictions into Redis...")
    pipe = r.pipeline(transaction=False)

    for row in results:
        key = f"{row['day_of_week']}:{row['hour_of_day']}:{row['category']}"
        value = float(row["prediction"])
        pipe.set(key, value)

    pipe.execute()

    print("Caching complete.")
    spark.stop()


if __name__ == "__main__":
    main()
