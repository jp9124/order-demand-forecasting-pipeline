from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("WordCount").getOrCreate()

df = spark.read.text("file:///opt/spark/app/sample.txt")
word_counts = df.selectExpr("explode(split(value, ' ')) as word") \
                .groupBy("word") \
                .count()

word_counts.show()
spark.stop()
