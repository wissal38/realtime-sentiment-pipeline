import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (col, from_json, lower, regexp_replace, trim,
                                   to_json, struct, current_timestamp)
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, DoubleType)
from pyspark.ml import PipelineModel

# "once" : traite tout ce qui est dans Kafka puis s'arrête (pour tester)
# "live" : tourne en continu et traite les nouveaux tweets au fil de l'eau
mode = sys.argv[1] if len(sys.argv) > 1 else "once"

spark = SparkSession.builder.appName("sentiment-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Structure des messages JSON envoyés par le producer
schema = StructType([
    StructField("id", StringType()),
    StructField("user", StringType()),
    StructField("text", StringType()),
    StructField("true_label", IntegerType()),
    StructField("sent_at", DoubleType()),
])

# 1. Rechargement du modèle entraîné à l'étape 4
model = PipelineModel.load("hdfs://namenode:9000/models/sentiment_LogisticRegression")

# 2. Lecture du flux Kafka (20 000 tweets maximum par lot)
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "tweets")
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 20000)
       .load())

# 3. JSON -> colonnes, puis même nettoyage que Pig
tweets = (raw.select(from_json(col("value").cast("string"), schema).alias("t"))
          .select("t.*")
          .withColumn("ts", current_timestamp()))

clean = lower(col("text"))
clean = regexp_replace(clean, r"https?://\S+|www\.\S+", "")
clean = regexp_replace(clean, r"@\w+", "")
clean = regexp_replace(clean, r"&\w+;", " ")
clean = regexp_replace(clean, r"[^a-z0-9\s]", "")
clean = trim(regexp_replace(clean, r"\s+", " "))
tweets = tweets.withColumn("text", clean).where(col("text") != "")

# 4. Traitement de chaque lot : prédiction, archivage, republication
def process(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    pred = model.transform(batch_df).select(
        "id", "user", "text", "true_label", "sent_at", "ts",
        col("prediction").cast("int").alias("prediction")).cache()

    # a) archive Parquet dans HDFS
    pred.write.mode("append").parquet("hdfs://namenode:9000/data/stream/predictions")

    # b) republication dans le topic Kafka "predictions"
    (pred.select(col("id").alias("key"),
                 to_json(struct("id", "user", "text", "prediction", "true_label", "ts")).alias("value"))
         .write.format("kafka")
         .option("kafka.bootstrap.servers", "kafka:9092")
         .option("topic", "predictions")
         .save())

    # c) résumé affiché dans la console
    n = pred.count()
    pos = pred.filter(col("prediction") == 1).count()
    ok = pred.filter(col("prediction") == col("true_label")).count()
    print("Lot %d : %d tweets | positifs %d | négatifs %d | accuracy %.3f"
          % (batch_id, n, pos, n - pos, ok / n), flush=True)
    pred.unpersist()

writer = (tweets.writeStream.foreachBatch(process)
          .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/stream"))

if mode == "once":
    query = writer.trigger(availableNow=True).start()
else:
    query = writer.trigger(processingTime="5 seconds").start()

query.awaitTermination()