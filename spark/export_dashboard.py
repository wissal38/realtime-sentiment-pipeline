from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("export_dashboard").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("hdfs://namenode:9000/data/stream/predictions")
# true_label peut valoir 0/4 (Sentiment140) ou 0/1 : on normalise en 0/1
df = df.withColumn("true_label", F.when(F.col("true_label") >= 1, 1).otherwise(0).cast("int"))
df = df.withColumn("prediction", F.col("prediction").cast("int"))
df = df.withColumn("ok", (F.col("true_label") == F.col("prediction")).cast("int")).cache()

OUT = "/spark/export"

def save(frame, name):
    (frame.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{OUT}/{name}"))

# 1) résumé global
save(df.agg(F.count("*").alias("total"),
            F.sum("prediction").alias("positifs"),
            F.sum("ok").alias("corrects")), "summary")

# 2) matrice de confusion
save(df.groupBy("true_label", "prediction").count(), "confusion")

# 3) volume et précision par minute
save(df.groupBy(F.date_trunc("minute", "ts").alias("minute"))
       .agg(F.count("*").alias("n"),
            F.sum("prediction").alias("positifs"),
            F.avg("ok").alias("accuracy"))
       .orderBy("minute"), "per_minute")

# 4) échantillon de 5000 tweets pour le tableau interactif
save(df.select("id", "user", "text", "true_label", "prediction", "ts")
       .orderBy(F.rand(42)).limit(5000), "sample")

print("Export terminé dans", OUT)
spark.stop()