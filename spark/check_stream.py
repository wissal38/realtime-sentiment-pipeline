from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, count, sum as _sum, when

spark = SparkSession.builder.appName("check-stream").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("hdfs://namenode:9000/data/stream/predictions")
total = df.count()
correct = df.filter(col("prediction") == col("true_label")).count()
print("Total de prédictions :", total)
print("Accuracy globale     : %.4f" % (correct / total))

# Agrégation par fenêtres d'une minute
(df.groupBy(window("ts", "1 minute"))
   .agg(count("*").alias("tweets"),
        _sum(when(col("prediction") == 1, 1).otherwise(0)).alias("positifs"),
        _sum(when(col("prediction") == 0, 1).otherwise(0)).alias("negatifs"))
   .orderBy("window")
   .show(truncate=False))