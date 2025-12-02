import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import DecisionTreeRegressor
from pyspark.ml import Pipeline

PROCESSED_PATH = "/opt/data/incremental/processed/orders.csv"
MODEL_PATH = "/opt/data/models/order_predictor"

def main():
    spark = SparkSession.builder.appName("OrderPredictionTraining").getOrCreate()

    print("Loading processed data...")
    df = spark.read.csv(PROCESSED_PATH, header=True, inferSchema=True)

    # df schema: order_dow, order_hour_of_day, category, items_count
    df = df.withColumnRenamed("order_dow", "day_of_week") \
           .withColumnRenamed("order_hour_of_day", "hour_of_day") \
           .withColumnRenamed("items_count", "total_count")

    # Feature engineering
    indexer = StringIndexer(inputCol="category", outputCol="category_index")
    assembler = VectorAssembler(
        inputCols=["day_of_week", "hour_of_day", "category_index"],
        outputCol="features"
    )

    model = DecisionTreeRegressor(
    featuresCol="features",
    labelCol="total_count",
    maxBins=512,
    maxDepth=10
    )



    pipeline = Pipeline(stages=[indexer, assembler, model])

    print("Training model...")
    trained_model = pipeline.fit(df)

    # Remove previous model if exists
    if os.path.exists(MODEL_PATH):
        print("Removing old model...")
        os.system(f"rm -rf {MODEL_PATH}")

    print("Saving new model...")
    trained_model.save(MODEL_PATH)

    print("Training complete.")
    spark.stop()

if __name__ == "__main__":
    main()
