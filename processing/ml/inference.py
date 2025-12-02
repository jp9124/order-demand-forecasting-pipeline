import sys
from pyspark.sql import SparkSession
from pyspark.sql import Row
from pyspark.ml import PipelineModel

MODEL_PATH = "/opt/data/models/order_predictor"

def main():
    if len(sys.argv) != 4:
        print("Usage: python3 inference.py <day_of_week> <hour_of_day> <category>")
        sys.exit(1)

    day = int(sys.argv[1])
    hour = int(sys.argv[2])
    category = sys.argv[3]

    spark = SparkSession.builder.appName("OrderPredictionInference").getOrCreate()

    print("Loading model...")
    model = PipelineModel.load(MODEL_PATH)

    # Create single-row DataFrame
    input_df = spark.createDataFrame([Row(
        day_of_week=day,
        hour_of_day=hour,
        category=category
    )])

    print("Running prediction...")
    result = model.transform(input_df).select("prediction").collect()[0][0]

    print(f"Predicted items: {result:.2f}")

    spark.stop()

if __name__ == "__main__":
    main()
