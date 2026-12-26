import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.ml import Pipeline
from pyspark.ml.feature import Tokenizer, StopWordsRemover, HashingTF, IDF
from pyspark.ml.classification import LogisticRegression, NaiveBayes
from pyspark.ml.evaluation import (BinaryClassificationEvaluator,
                                   MulticlassClassificationEvaluator)

# Fraction des données utilisée : 0.05 pour tester, 1.0 pour tout le fichier
fraction = float(sys.argv[1]) if len(sys.argv) > 1 else 1.0

spark = SparkSession.builder.appName("sentiment-train").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Lecture du fichier ORC produit par Hive
df = (spark.read.orc("hdfs://namenode:9000/user/hive/warehouse/sentiment.db/tweets_orc")
      .select(col("label").cast("double").alias("label"),
              col("tweet_text").alias("text"))
      .where(col("text").isNotNull() & (col("text") != "")))

if fraction < 1.0:
    df = df.sample(withReplacement=False, fraction=fraction, seed=42)

# 2. Découpage aléatoire 80 % entraînement / 20 % test
train, test = df.randomSplit([0.8, 0.2], seed=42)
train.cache()
print("Tweets entraînement :", train.count(), "| test :", test.count())

# 3. Étapes de préparation du texte (communes aux deux modèles)
tokenizer = Tokenizer(inputCol="text", outputCol="words")
remover   = StopWordsRemover(inputCol="words", outputCol="filtered")
tf        = HashingTF(inputCol="filtered", outputCol="rawFeatures", numFeatures=1 << 18)
idf       = IDF(inputCol="rawFeatures", outputCol="features", minDocFreq=3)

models = {
    "LogisticRegression": LogisticRegression(maxIter=20, regParam=0.01),
    "NaiveBayes":         NaiveBayes(smoothing=1.0, modelType="multinomial"),
}

auc_eval = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="probability",
                                         metricName="areaUnderROC")
acc_eval = MulticlassClassificationEvaluator(labelCol="label", metricName="accuracy")
f1_eval  = MulticlassClassificationEvaluator(labelCol="label", metricName="f1")

# 4. Entraînement, évaluation et sauvegarde de chaque modèle
for name, classifier in models.items():
    pipeline = Pipeline(stages=[tokenizer, remover, tf, idf, classifier])
    t0 = time.time()
    model = pipeline.fit(train)
    train_time = time.time() - t0

    pred = model.transform(test)
    print("==== %s ====" % name)
    print("AUC      : %.4f" % auc_eval.evaluate(pred))
    print("Accuracy : %.4f" % acc_eval.evaluate(pred))
    print("F1       : %.4f" % f1_eval.evaluate(pred))
    print("Temps d'entraînement : %.1f s" % train_time)

    model.write().overwrite().save("hdfs://namenode:9000/models/sentiment_" + name)

spark.stop()